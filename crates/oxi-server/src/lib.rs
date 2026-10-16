mod inbox;
use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
pub use inbox::IngestConfig;
use oxi_catalog::{Credentials, Store};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Semaphore;
use tower_http::{
    cors::{Any, CorsLayer},
    timeout::TimeoutLayer,
};

#[derive(Clone)]
pub struct App {
    store: Arc<Mutex<Store>>,
    keys: Credentials,
    slots: Arc<Semaphore>,
    control_slots: Arc<Semaphore>,
    db_slots: Arc<Semaphore>,
    decode_slots: Arc<Semaphore>,
    inbox: inbox::Inbox,
    ingest_config: IngestConfig,
}

impl App {
    pub fn new(store: Store) -> anyhow::Result<Self> {
        Self::with_config(store, IngestConfig::default())
    }
    pub fn with_config(store: Store, config: IngestConfig) -> anyhow::Result<Self> {
        let keys = store.credentials()?;
        let inbox = inbox::Inbox::start(Store::open(store.directory())?, config.clone())?;
        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            keys,
            slots: Arc::new(Semaphore::new(128)),
            control_slots: Arc::new(Semaphore::new(16)),
            db_slots: Arc::new(Semaphore::new(16)),
            decode_slots: Arc::new(Semaphore::new(8)),
            inbox,
            ingest_config: config,
        })
    }
    async fn db<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Store) -> anyhow::Result<T> + Send + 'static,
    ) -> Result<T, ApiError> {
        let store = self.store.clone();
        let permit = self
            .db_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ApiError::unavailable())?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut store = store
                .lock()
                .map_err(|_| anyhow::anyhow!("database mutex poisoned"))?;
            work(&mut store)
        })
        .await
        .map_err(|_| ApiError::unavailable())?
        .map_err(|err| {
            eprintln!("database operation failed: {err}");
            ApiError::unavailable()
        })
    }
}

pub fn router(app: App) -> Router {
    let ingest = Router::new()
        .route("/api/{project}/envelope/", axum::routing::post(envelope))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::POST, Method::OPTIONS])
                .allow_headers([
                    header::CONTENT_TYPE,
                    header::CONTENT_ENCODING,
                    axum::http::HeaderName::from_static("x-sentry-auth"),
                ])
                .expose_headers([
                    header::RETRY_AFTER,
                    axum::http::HeaderName::from_static("x-sentry-rate-limits"),
                ]),
        );
    Router::new().merge(ingest)
        .route("/", get(|| async { Json(json!({"name":"oxiscope","status":"poc","project_id":1,"capabilities":"/api/v1/capabilities"})) }))
        .route("/health/live", get(|| async { Json(json!({"status":"ok"})) }))
        .route("/health/ready", get(ready))
        .route("/api/v1/capabilities", get(|| async { Json(json!({"schema_version":1,"signals":["errors"],"projects":1,"mcp":"stdio","max_event_bytes":oxi_ingest::MAX_EVENT,"unsupported":["source_maps","traces","logs","replay","profiles","attachments"],"durability":"SQLite inbox WAL synchronous=FULL before HTTP success; asynchronous indexing","ingest_receipt":"durable_queue","queue_status":"/api/v1/queue"})) }))
        .route("/api/v1/queue", get(queue)).route("/api/v1/issues", get(issues))
        .route("/api/v1/issues/{id}", get(issue))
        .route("/api/v1/events/{id}", get(event))
        .layer(DefaultBodyLimit::max(oxi_ingest::MAX_BODY))
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_secs(15)))
        .layer(middleware::from_fn_with_state(app.clone(), capacity))
        .layer(middleware::from_fn(error_contract))
        .with_state(app)
}

// Normalize framework rejections as well as application errors. Keep status and
// headers (including CORS) intact; do not expose parser internals to clients.
async fn error_contract(request: Request, next: Next) -> Response {
    let ingest_origin = request.uri().path().starts_with("/api/")
        && request.uri().path().ends_with("/envelope/")
        && request.headers().contains_key(header::ORIGIN);
    let response = next.run(request).await;
    let status = response.status();
    if !status.is_client_error() && !status.is_server_error() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let bytes = to_bytes(body, 65536).await.unwrap_or_default();
    let original = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
    let message = original["error"]
        .as_str()
        .unwrap_or_else(|| status.canonical_reason().unwrap_or("Request failed"));
    let code = match status {
        StatusCode::BAD_REQUEST => "invalid_request",
        StatusCode::UNAUTHORIZED => "unauthorized",
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::METHOD_NOT_ALLOWED => "method_not_allowed",
        StatusCode::PAYLOAD_TOO_LARGE => "payload_too_large",
        StatusCode::REQUEST_TIMEOUT => "request_timeout",
        StatusCode::TOO_MANY_REQUESTS => "rate_limited",
        StatusCode::SERVICE_UNAVAILABLE => "unavailable",
        _ => "request_failed",
    };
    let retryable = matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::SERVICE_UNAVAILABLE
    );
    if status == StatusCode::SERVICE_UNAVAILABLE {
        parts
            .headers
            .entry(header::RETRY_AFTER)
            .or_insert(axum::http::HeaderValue::from_static("1"));
    }
    parts.headers.insert(
        header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    parts.headers.remove(header::CONTENT_LENGTH);
    // Capacity and timeout layers can reject before the ingestion CORS layer.
    if ingest_origin {
        parts.headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            axum::http::HeaderValue::from_static("*"),
        );
        parts.headers.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            axum::http::HeaderValue::from_static("retry-after,x-sentry-rate-limits"),
        );
    }

    Response::from_parts(
        parts,
        Body::from(json!({"error":message,"code":code,"retryable":retryable}).to_string()),
    )
}

async fn capacity(State(app): State<App>, request: Request, next: Next) -> Response {
    let slots = if request.uri().path().starts_with("/api/")
        && request.uri().path().ends_with("/envelope/")
    {
        &app.slots
    } else {
        &app.control_slots
    };
    let Ok(_slot) = slots.clone().try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "1")],
            Json(json!({"error":"server busy"})),
        )
            .into_response();
    };
    next.run(request).await
}

#[derive(Debug)]
struct ApiError(StatusCode, &'static str);
impl ApiError {
    fn unavailable() -> Self {
        Self(StatusCode::SERVICE_UNAVAILABLE, "storage unavailable")
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}

fn read_auth(headers: &HeaderMap, expected: &str) -> Result<(), ApiError> {
    let actual = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    if actual.is_some_and(|v| secret_equal(v, expected)) {
        Ok(())
    } else {
        Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "API bearer token required",
        ))
    }
}

fn secret_equal(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.bytes()
        .zip(b.bytes())
        .fold(0u8, |diff, (a, b)| diff | (a ^ b))
        == 0
}

async fn ready(State(app): State<App>) -> Result<Json<Value>, ApiError> {
    if !app.inbox.alive() {
        return Err(ApiError::unavailable());
    }
    app.db(|s| s.ready()).await?;
    Ok(Json(json!({"status":"ready"})))
}

async fn queue(State(app): State<App>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let mut stats = app.db(|s| s.queue_stats()).await?;
    stats["max_pending_bytes"] = json!(app.ingest_config.max_pending_bytes);
    stats["index_batch_bytes"] = json!(app.ingest_config.index_batch_bytes);
    stats["index_delay_ms"] = json!(app.ingest_config.index_delay.as_millis());
    stats["index_catch_up"] = json!(app.ingest_config.index_catch_up);
    stats["worker_alive"] = json!(app.inbox.alive());
    stats["indexing_errors_since_start"] = json!(app.inbox.indexing_errors());
    Ok(Json(stats))
}

async fn envelope(
    State(app): State<App>,
    Path(project): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    if project != "1" {
        return Err(ApiError(StatusCode::NOT_FOUND, "unknown project"));
    }
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let decode_slot = app
        .decode_slots
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| ApiError::unavailable())?;
    let decoded = tokio::task::spawn_blocking(move || {
        let _slot = decode_slot;
        oxi_ingest::decode(&body, &encoding)
    })
    .await
    .map_err(|_| ApiError::unavailable())?
    .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.0))?;
    let mut supplied = Vec::new();
    if let Some(key) = query.get("sentry_key") {
        supplied.push(key.clone());
    }
    if let Some(auth) = headers.get("x-sentry-auth") {
        let auth = auth
            .to_str()
            .map_err(|_| ApiError(StatusCode::UNAUTHORIZED, "invalid Sentry auth"))?;
        let auth = auth
            .strip_prefix("Sentry ")
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "invalid Sentry auth"))?;
        let key = auth
            .split(',')
            .find_map(|s| s.trim().strip_prefix("sentry_key="))
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "missing Sentry key"))?;
        supplied.push(key.to_owned());
    }
    if let Some(dsn) = decoded.header.get("dsn") {
        let dsn = dsn
            .as_str()
            .and_then(|s| url::Url::parse(s).ok())
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "invalid envelope DSN"))?;
        if dsn.path().trim_matches('/') != project {
            return Err(ApiError(StatusCode::UNAUTHORIZED, "DSN project mismatch"));
        }
        supplied.push(dsn.username().to_owned());
    }
    if supplied.is_empty()
        || supplied
            .iter()
            .any(|k| !secret_equal(k, &app.keys.ingest_key))
    {
        return Err(ApiError(StatusCode::UNAUTHORIZED, "invalid Sentry key"));
    }
    // Validate UUIDs at the edge so bad requests are 400, not storage errors.
    for event in &decoded.events {
        if let Some(id) = event.get("event_id")
            && !oxi_catalog::valid_event_id(id)
        {
            return Err(ApiError(StatusCode::BAD_REQUEST, "invalid event_id"));
        }
    }
    let result = app
        .inbox
        .enqueue(decoded.events)
        .await
        .map_err(|e| match e {
            inbox::Failure::Capacity => ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "ingest queue capacity exhausted",
            ),
            inbox::Failure::Storage => ApiError::unavailable(),
        })?;
    Ok(Json(
        json!({"id":result.event_ids.first(),"accepted":result.accepted,"duplicates":result.duplicates,
        "event_ids":result.event_ids,"ignored_items":decoded.ignored,"queued":true,"durability":"sqlite_wal_full"}),
    ))
}

#[derive(Deserialize)]
struct Page {
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    offset: usize,
}
fn default_limit() -> usize {
    20
}

async fn issues(
    State(app): State<App>,
    headers: HeaderMap,
    Query(page): Query<Page>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=100).contains(&page.limit) || page.offset > 1_000_000 {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    Ok(Json(
        app.db(move |s| s.issues(page.limit, page.offset)).await?,
    ))
}
async fn issue(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    app.db(move |s| s.issue(&id))
        .await?
        .map(Json)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "issue not found"))
}
async fn event(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    app.db(move |s| s.event(&id))
        .await?
        .map(Json)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "event not found"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use tower::ServiceExt;
    #[tokio::test]
    async fn overload_is_bounded_and_reports_unavailability() {
        let dir = tempfile::tempdir().unwrap();
        let app = App::new(Store::open(dir.path()).unwrap()).unwrap();
        let permit = app.slots.clone().acquire_many_owned(128).await.unwrap();
        let res = router(app.clone())
            .oneshot(
                Request::post("/api/1/envelope/")
                    .header("origin", "http://localhost:3000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(res.headers()["retry-after"], "1");
        assert_eq!(res.headers()["access-control-allow-origin"], "*");
        assert!(
            res.headers()["access-control-expose-headers"]
                .to_str()
                .unwrap()
                .contains("retry-after")
        );
        let body: Value =
            serde_json::from_slice(&to_bytes(res.into_body(), 65536).await.unwrap()).unwrap();
        assert_eq!(body["code"], "unavailable");
        assert_eq!(body["retryable"], true);
        let health = router(app.clone())
            .oneshot(Request::get("/health/ready").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            health.status(),
            StatusCode::OK,
            "ingest overload must not consume health admission slots"
        );
        drop(permit);
        let _db_permit = app.db_slots.clone().acquire_many_owned(16).await.unwrap();
        let res = router(app)
            .oneshot(Request::get("/health/ready").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(res.headers()["retry-after"], "1");
    }
}
