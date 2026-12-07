mod apm;
mod inbox;
pub use apm::{ApmConfig, hmac_sha256_hex};
use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use dashmap::DashMap;
pub use inbox::IngestConfig;
use oxi_catalog::{
    Credentials, IssueListQuery, Store,
    apm::{
        AggregateTraceOptions, EndpointDetailQuery, EndpointListQuery, TraceNodeDetailQuery,
        validate_latency_range_param,
    },
    logs::{DiagnoseQuery, LogListQuery, LogPatternQuery, LogStatsQuery},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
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
    projects: Arc<DashMap<String, (i64, String)>>,
    ingest_keys: Arc<DashMap<String, i64>>,
    project_naming: Arc<DashMap<i64, oxi_ingest::EndpointNaming>>,
    slots: Arc<Semaphore>,
    control_slots: Arc<Semaphore>,
    db_slots: Arc<Semaphore>,
    decode_slots: Arc<Semaphore>,
    inbox: inbox::Inbox,
    apm: apm::ApmAggregator,
    otlp_assembler: apm::OtlpTraceAssembler,
    ingest_config: IngestConfig,
    apm_config: ApmConfig,
    forwarder: Option<apm::ErrorForwarder>,
}

impl App {
    pub fn new(store: Store) -> anyhow::Result<Self> {
        Self::with_configs(store, IngestConfig::default(), ApmConfig::default())
    }
    pub fn with_config(store: Store, config: IngestConfig) -> anyhow::Result<Self> {
        Self::with_configs(store, config, ApmConfig::default())
    }
    pub fn with_configs(
        mut store: Store,
        ingest_config: IngestConfig,
        apm_config: ApmConfig,
    ) -> anyhow::Result<Self> {
        store.set_allocation_thresholds(
            apm_config.high_allocations_warn,
            apm_config.high_allocations_critical,
        );
        let keys = store.credentials()?;
        let projects_map = DashMap::new();
        let keys_map = DashMap::new();
        let naming_map = Arc::new(DashMap::new());
        for p in store.projects()? {
            projects_map.insert(p.id.to_string(), (p.id, p.ingest_key.clone()));
            projects_map.insert(p.slug, (p.id, p.ingest_key.clone()));
            keys_map.insert(p.ingest_key, p.id);
            let naming = oxi_ingest::EndpointNaming::parse(&p.endpoint_naming).unwrap_or_default();
            naming_map.insert(p.id, naming);
        }
        let notifier = apm_config
            .alert_webhook_url
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|url| {
                apm::AlertNotifier::start(
                    url,
                    apm_config.alert_webhook_secret.as_deref(),
                    apm_config.alert_base_url.as_deref(),
                )
            })
            .transpose()?;
        let inbox = inbox::Inbox::start_with_notifier(
            Store::open(store.directory())?,
            ingest_config.clone(),
            notifier.clone(),
        )?;
        let mut apm_store = Store::open(store.directory())?;
        apm_store.set_allocation_thresholds(
            apm_config.high_allocations_warn,
            apm_config.high_allocations_critical,
        );
        let apm = apm::ApmAggregator::start(apm_store, apm_config.clone(), notifier)?;
        let otlp_assembler = apm::OtlpTraceAssembler::start(
            apm_config.otlp_trace_idle,
            apm.clone(),
            naming_map.clone(),
        );
        let forwarder = apm_config
            .forward_errors_dsn
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|dsn| -> anyhow::Result<apm::ErrorForwarder> {
                let fwd_store = Store::open(store.directory())?;
                apm::ErrorForwarder::start(dsn, Some(fwd_store))
            })
            .transpose()?;
        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            keys,
            projects: Arc::new(projects_map),
            ingest_keys: Arc::new(keys_map),
            project_naming: naming_map,
            slots: Arc::new(Semaphore::new(apm_config.http_slots)),
            control_slots: Arc::new(Semaphore::new(16)),
            db_slots: Arc::new(Semaphore::new(16)),
            decode_slots: Arc::new(Semaphore::new(apm_config.decode_slots)),
            inbox,
            apm,
            otlp_assembler,
            ingest_config,
            apm_config,
            forwarder,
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

fn is_ingest_path(path: &str) -> bool {
    path == "/api/tunnel"
        || path == "/api/tunnel/"
        || path == "/v1/traces"
        || path == "/v1/logs"
        || (path.starts_with("/api/")
            && (path.ends_with("/envelope/")
                || path.ends_with("/envelope")
                || path.ends_with("/store/")
                || path.ends_with("/store")
                || path.ends_with("/otlp/v1/traces")
                || path.ends_with("/otlp/v1/logs")))
}

pub fn router(app: App) -> Router {
    let ingest = Router::new()
        .route("/api/{project}/envelope/", post(envelope))
        .route("/api/{project}/envelope", post(envelope))
        .route("/api/{project}/store/", post(store_endpoint))
        .route("/api/{project}/store", post(store_endpoint))
        .route("/api/tunnel", post(tunnel))
        .route("/api/tunnel/", post(tunnel))
        .route("/v1/traces", post(otlp_traces_root))
        .route("/api/{project}/otlp/v1/traces", post(otlp_traces_project))
        .route(
            "/api/{project}/integration/otlp/v1/traces",
            post(otlp_traces_project),
        )
        .route("/v1/logs", post(otlp_logs_root))
        .route("/api/{project}/otlp/v1/logs", post(otlp_logs_project))
        .route(
            "/api/{project}/integration/otlp/v1/logs",
            post(otlp_logs_project),
        )
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::POST, Method::OPTIONS])
                .allow_headers([
                    header::CONTENT_TYPE,
                    header::CONTENT_ENCODING,
                    header::AUTHORIZATION,
                    HeaderName::from_static("x-sentry-auth"),
                    HeaderName::from_static("x-oxiscope-key"),
                ])
                .expose_headers([
                    header::RETRY_AFTER,
                    HeaderName::from_static("x-sentry-rate-limits"),
                ]),
        );
    let read_api = Router::new()
        .route("/api/v1/queue", get(queue))
        .route("/api/v1/diagnose", get(diagnose))
        .route("/api/v1/projects", get(list_projects).post(create_project))
        .route(
            "/api/v1/projects/{id}",
            axum::routing::patch(update_project),
        )
        .route("/api/v1/issues", get(issues))
        .route("/api/v1/issues/{id}", get(issue).patch(update_issue_status))
        .route("/api/v1/issues/{id}/context", get(issue_context))
        .route("/api/v1/issues/{id}/status", post(update_issue_status))
        .route("/api/v1/events/{id}", get(event))
        .route("/api/v1/logs", get(logs_query))
        .route("/api/v1/logs/patterns", get(logs_patterns))
        .route("/api/v1/logs/stats", get(logs_stats))
        .route("/api/v1/logs/ingest", post(cli_logs_ingest))
        .route("/api/v1/apm/endpoints", get(apm_endpoints))
        .route("/api/v1/apm/endpoints/detail", get(apm_endpoint_detail))
        .route(
            "/api/v1/apm/endpoints/trace-node",
            get(apm_endpoint_trace_node),
        )
        .route("/api/v1/apm/n-plus-one", get(apm_n_plus_one))
        .route("/api/v1/apm/traces/{id}", get(apm_trace))
        .route("/api/v1/apm/flush", post(apm_flush))
        .route("/api/v1/apm/trends", get(apm_trends))
        .route("/api/v1/deploys", get(list_deploys).post(record_deploy))
        .route("/api/v1/releases", get(releases))
        .route("/api/v1/monitors", get(monitors))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST, Method::PATCH, Method::OPTIONS])
                .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE]),
        );

    let mcp_service = oxi_mcp::streamable_http_service(
        oxi_mcp::StoreMcpBackend::shared(app.store.clone(), app.db_slots.clone()),
        app.apm_config.mcp_allow_writes,
    );
    let mcp_router = Router::new()
        .route_service("/mcp", mcp_service.clone())
        .route_service("/mcp/", mcp_service)
        .layer(middleware::from_fn_with_state(app.clone(), mcp_auth))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST, Method::DELETE, Method::OPTIONS])
                .allow_headers([
                    header::AUTHORIZATION,
                    header::CONTENT_TYPE,
                    header::ACCEPT,
                    HeaderName::from_static("mcp-session-id"),
                    HeaderName::from_static("mcp-protocol-version"),
                    HeaderName::from_static("last-event-id"),
                ])
                .expose_headers([
                    HeaderName::from_static("mcp-session-id"),
                    HeaderName::from_static("mcp-protocol-version"),
                ]),
        );

    let core = Router::new()
        .merge(ingest)
        .merge(read_api)
        .route("/", get(|| async { Json(json!({"name":"oxiscope","status":"apm+errors+otlp","project_id":1,"ui":"/ui","mcp":"/mcp","capabilities":"/api/v1/capabilities"})) }))
        .route("/ui", get(serve_ui_index))
        .route("/ui/", get(serve_ui_index))
        .route("/ui/{*path}", get(serve_ui_asset))
        .route("/health/live", get(|| async { Json(json!({"status":"ok"})) }))
        .route("/health/ready", get(ready))
        .route(
            "/api/v1/capabilities",
            get(|State(app): State<App>| async move {
                Json(json!({
                    "schema_version": 9,
                    "signals": ["errors","transactions","profiles","sessions","deploys","check_ins","client_reports","logs","otlp_traces","otlp_logs"],
                    "projects": "multi",
                    "tunnel": "/api/tunnel",
                    "otlp": "/v1/traces",
                    "otlp_logs": "/v1/logs",
                    "deploys": "/api/v1/deploys",
                    "trends": "/api/v1/apm/trends",
                    "diagnose": "/api/v1/diagnose",
                    "mcp": "stdio+streamable-http",
                    "mcp_endpoint": "/mcp",
                    "ui": "/ui",
                    "max_event_bytes": oxi_ingest::MAX_EVENT,
                    "max_transaction_bytes": oxi_ingest::MAX_TRANSACTION,
                    "trace_retention_days": app.apm_config.trace_retention_days,
                    "rollup_retention_days": app.apm_config.rollup_retention_days,
                    "otlp_trace_idle_ms": app.apm_config.otlp_trace_idle.as_millis() as u64,
                    "retention": {
                        "trace_retention_days": app.apm_config.trace_retention_days,
                        "rollup_retention_days": app.apm_config.rollup_retention_days,
                        "errors_pruned": false
                    },
                    "unsupported": ["source_maps","replay","attachments"],
                    "durability": "SQLite inbox WAL synchronous=FULL for errors; sharded 1m rollups + Zstd exemplars for APM & logs",
                    "ingest_receipt": "durable_queue",
                    "queue_status": "/api/v1/queue"
                }))
            }),
        )
        .layer(DefaultBodyLimit::max(oxi_ingest::MAX_BODY))
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_secs(15)))
        .layer(middleware::from_fn_with_state(app.clone(), capacity))
        .with_state(app);

    Router::new()
        .merge(core)
        .merge(mcp_router)
        .layer(middleware::from_fn(error_contract))
}

async fn mcp_auth(State(app): State<App>, request: Request, next: Next) -> Response {
    if read_auth(request.headers(), &app.keys.api_token).is_err() {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            Json(json!({
                "error": "unauthorized",
                "code": "unauthorized",
                "retryable": false
            })),
        )
            .into_response();
    }
    next.run(request).await
}

async fn serve_ui_index(State(app): State<App>) -> Response {
    if let Some(dir) = app.apm_config.ui_dir.as_ref()
        && let Ok(bytes) = tokio::fs::read(dir.join("index.html")).await
    {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            bytes,
        )
            .into_response();
    }
    Html(include_str!("ui.html")).into_response()
}

async fn serve_ui_asset(State(app): State<App>, Path(path): Path<String>) -> Response {
    let Some(dir) = app.apm_config.ui_dir.as_ref() else {
        return ApiError(StatusCode::NOT_FOUND, "ui asset not found").into_response();
    };
    let clean = path.trim_start_matches('/');
    if clean.is_empty() || clean.contains('\\') || clean.contains('\0') {
        return ApiError(StatusCode::BAD_REQUEST, "invalid ui asset path").into_response();
    }
    let rel = std::path::Path::new(clean);
    if rel
        .components()
        .any(|c| !matches!(c, std::path::Component::Normal(_)))
    {
        return ApiError(StatusCode::BAD_REQUEST, "invalid ui asset path").into_response();
    }
    let target = dir.join(rel);
    let Ok(bytes) = tokio::fs::read(&target).await else {
        return ApiError(StatusCode::NOT_FOUND, "ui asset not found").into_response();
    };
    let mime = match rel.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "wasm" => "application/wasm",
        "css" => "text/css; charset=utf-8",
        "json" | "webmanifest" => "application/json; charset=utf-8",
        "png" => "image/png",
        "svg" => "image/svg+xml",
        "ico" => "image/x-icon",
        "ttf" => "font/ttf",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    };
    (StatusCode::OK, [(header::CONTENT_TYPE, mime)], bytes).into_response()
}

// Normalize framework rejections as well as application errors. Keep status and
// headers (including CORS) intact; do not expose parser internals to clients.
async fn error_contract(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if path == "/mcp" || path == "/mcp/" {
        return next.run(request).await;
    }
    let ingest_origin = is_ingest_path(path) && request.headers().contains_key(header::ORIGIN);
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
    let path = request.uri().path();
    if path == "/ui" || path.starts_with("/ui/") {
        return next.run(request).await;
    }
    let slots = if is_ingest_path(path) {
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
    if !app.inbox.alive() || !app.apm.alive() {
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
    stats["apm_alive"] = json!(app.apm.alive());
    stats["apm_flush_ms"] = json!(app.apm_config.flush_interval.as_millis());
    stats["high_allocations_warn"] = json!(app.apm_config.high_allocations_warn);
    stats["high_allocations_critical"] = json!(app.apm_config.high_allocations_critical);
    stats["indexing_errors_since_start"] = json!(app.inbox.indexing_errors());
    stats["error_forwarder"] = app.forwarder.as_ref().map_or_else(
        apm::ErrorForwarder::disabled_stats,
        apm::ErrorForwarder::stats,
    );
    Ok(Json(stats))
}

fn parse_sentry_auth_header(raw: &str) -> Result<String, ApiError> {
    let body = raw
        .strip_prefix("Sentry ")
        .ok_or(ApiError(StatusCode::UNAUTHORIZED, "invalid Sentry auth"))?;
    body.split(',')
        .find_map(|s| s.trim().strip_prefix("sentry_key="))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or(ApiError(StatusCode::UNAUTHORIZED, "missing Sentry key"))
}

fn authorize_ingest(
    project: &str,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
    envelope_dsn: Option<&Value>,
    expected_key: &str,
) -> Result<(), ApiError> {
    let mut supplied = Vec::new();
    if let Some(key) = query.get("sentry_key") {
        supplied.push(key.clone());
    }
    if let Some(auth) = headers.get("x-sentry-auth") {
        let auth = auth
            .to_str()
            .map_err(|_| ApiError(StatusCode::UNAUTHORIZED, "invalid Sentry auth"))?;
        supplied.push(parse_sentry_auth_header(auth)?);
    }
    if let Some(auth) = headers.get(header::AUTHORIZATION)
        && let Ok(s) = auth.to_str()
        && s.starts_with("Sentry ")
    {
        supplied.push(parse_sentry_auth_header(s)?);
    }
    if let Some(dsn) = envelope_dsn {
        let dsn = dsn
            .as_str()
            .and_then(|s| url::Url::parse(s).ok())
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "invalid envelope DSN"))?;
        if dsn.path().trim_matches('/') != project {
            return Err(ApiError(StatusCode::UNAUTHORIZED, "DSN project mismatch"));
        }
        supplied.push(dsn.username().to_owned());
    }
    if supplied.is_empty() || supplied.iter().any(|k| !secret_equal(k, expected_key)) {
        return Err(ApiError(StatusCode::UNAUTHORIZED, "invalid Sentry key"));
    }
    Ok(())
}

fn rate_limited_transactions_response() -> Response {
    let mut response = (
        StatusCode::TOO_MANY_REQUESTS,
        Json(json!({"error":"transaction rate limit exceeded"})),
    )
        .into_response();
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
    response.headers_mut().insert(
        HeaderName::from_static("x-sentry-rate-limits"),
        HeaderValue::from_static("60:transaction:project"),
    );
    response
}

async fn process_decoded_envelope(
    app: &App,
    project_id: i64,
    mut decoded: oxi_ingest::Envelope,
) -> Response {
    let naming = app
        .project_naming
        .get(&project_id)
        .map(|v| *v)
        .unwrap_or_default();
    decoded.apply_endpoint_naming(naming);
    // Validate UUIDs at the edge so bad requests are 400, not storage errors.
    for event in &decoded.events {
        if let Some(id) = event.get("event_id")
            && !oxi_catalog::valid_event_id(id)
        {
            return ApiError(StatusCode::BAD_REQUEST, "invalid event_id").into_response();
        }
    }

    let mut accepted = 0usize;
    let mut duplicates = 0usize;
    let mut event_ids = Vec::new();
    if !decoded.events.is_empty() {
        let forward_payload = app.forwarder.as_ref().map(|_| decoded.events.clone());
        match app.inbox.enqueue_project(project_id, decoded.events).await {
            Ok(result) => {
                accepted = result.accepted;
                duplicates = result.duplicates;
                event_ids = result.event_ids;
                if let (Some(fwd), Some(events)) = (app.forwarder.as_ref(), forward_payload) {
                    fwd.forward(events);
                }
            }
            Err(inbox::Failure::Capacity) => {
                return ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ingest queue capacity exhausted",
                )
                .into_response();
            }
            Err(inbox::Failure::Storage) => return ApiError::unavailable().into_response(),
        }
    }

    let tx_count = decoded.transactions.len();
    let prof_count = decoded.profiles.len();
    let sess_count = decoded.sessions.len();
    let ci_count = decoded.check_ins.len();
    let log_count = decoded.logs.len();
    if (tx_count > 0
        || prof_count > 0
        || sess_count > 0
        || ci_count > 0
        || !decoded.client_reports.is_empty())
        && let Err(apm::ApmOverload) = app.apm.record_telemetry(
            project_id,
            decoded.transactions,
            decoded.profiles,
            decoded.sessions,
            decoded.check_ins,
            decoded.client_reports,
        )
    {
        return rate_limited_transactions_response();
    }
    if log_count > 0
        && let Err(apm::ApmOverload) = app.apm.record_logs(project_id, decoded.logs)
    {
        return rate_limited_transactions_response();
    }

    Json(json!({
        "id": event_ids.first(),
        "accepted": accepted,
        "duplicates": duplicates,
        "event_ids": event_ids,
        "transactions_accepted": tx_count,
        "profiles_accepted": prof_count,
        "sessions_accepted": sess_count,
        "check_ins_accepted": ci_count,
        "logs_accepted": log_count,
        "ignored_items": decoded.ignored,
        "queued": true,
        "durability": "sqlite_wal_full"
    }))
    .into_response()
}

async fn decode_envelope_body(
    app: &App,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<oxi_ingest::Envelope, ApiError> {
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
    tokio::task::spawn_blocking(move || {
        let _slot = decode_slot;
        oxi_ingest::decode(&body, &encoding)
    })
    .await
    .map_err(|_| ApiError::unavailable())?
    .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.0))
}

async fn envelope(
    State(app): State<App>,
    Path(project): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(proj) = app.projects.get(&project) else {
        return ApiError(StatusCode::NOT_FOUND, "unknown project").into_response();
    };
    let (project_id, expected_key) = proj.value().clone();
    drop(proj);

    let decoded = match decode_envelope_body(&app, &headers, body).await {
        Ok(d) => d,
        Err(err) => return err.into_response(),
    };

    if let Err(err) = authorize_ingest(
        &project,
        &query,
        &headers,
        decoded.header.get("dsn"),
        &expected_key,
    ) {
        return err.into_response();
    }

    process_decoded_envelope(&app, project_id, decoded).await
}

async fn tunnel(State(app): State<App>, headers: HeaderMap, body: Bytes) -> Response {
    let decoded = match decode_envelope_body(&app, &headers, body).await {
        Ok(d) => d,
        Err(err) => return err.into_response(),
    };
    let Some(dsn_val) = decoded.header.get("dsn").and_then(Value::as_str) else {
        return ApiError(StatusCode::UNAUTHORIZED, "tunnel envelope missing dsn").into_response();
    };
    let Ok(dsn) = url::Url::parse(dsn_val) else {
        return ApiError(StatusCode::UNAUTHORIZED, "invalid envelope DSN").into_response();
    };
    let project = dsn.path().trim_matches('/').to_owned();
    let Some(proj) = app.projects.get(&project) else {
        return ApiError(StatusCode::NOT_FOUND, "unknown project").into_response();
    };
    let (project_id, expected_key) = proj.value().clone();
    drop(proj);
    if dsn.username().is_empty() || !secret_equal(dsn.username(), &expected_key) {
        return ApiError(StatusCode::UNAUTHORIZED, "invalid Sentry key").into_response();
    }
    process_decoded_envelope(&app, project_id, decoded).await
}

fn extract_otlp_key(query: &HashMap<String, String>, headers: &HeaderMap) -> Option<String> {
    if let Some(k) = query.get("sentry_key").filter(|s| !s.is_empty()) {
        return Some(k.clone());
    }
    if let Some(k) = headers
        .get("x-oxiscope-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(k.to_owned());
    }
    if let Some(auth) = headers.get("x-sentry-auth").and_then(|v| v.to_str().ok())
        && let Ok(k) = parse_sentry_auth_header(auth)
    {
        return Some(k);
    }
    if let Some(auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(bearer) = auth
            .strip_prefix("Bearer ")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(bearer.to_owned());
        }
        if auth.starts_with("Sentry ")
            && let Ok(k) = parse_sentry_auth_header(auth)
        {
            return Some(k);
        }
    }
    None
}

async fn otlp_traces_root(
    State(app): State<App>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ingest_otlp_traces(app, None, query, headers, body).await
}

async fn otlp_traces_project(
    State(app): State<App>,
    Path(project): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ingest_otlp_traces(app, Some(project), query, headers, body).await
}

async fn otlp_logs_root(
    State(app): State<App>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ingest_otlp_logs(app, None, query, headers, body).await
}

async fn otlp_logs_project(
    State(app): State<App>,
    Path(project): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    ingest_otlp_logs(app, Some(project), query, headers, body).await
}

fn resolve_otlp_project(
    app: &App,
    project: Option<String>,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
) -> Result<i64, ApiError> {
    let supplied_key = extract_otlp_key(query, headers)
        .ok_or(ApiError(StatusCode::UNAUTHORIZED, "missing ingest key"))?;
    if let Some(proj_ref) = project {
        let proj = app
            .projects
            .get(&proj_ref)
            .ok_or(ApiError(StatusCode::NOT_FOUND, "unknown project"))?;
        let (pid, expected_key) = proj.value().clone();
        drop(proj);
        if !secret_equal(&supplied_key, &expected_key) {
            return Err(ApiError(StatusCode::UNAUTHORIZED, "invalid ingest key"));
        }
        Ok(pid)
    } else {
        let entry = app
            .ingest_keys
            .get(&supplied_key)
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "invalid ingest key"))?;
        let pid = *entry.value();
        drop(entry);
        let proj = app
            .projects
            .get(&pid.to_string())
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "invalid ingest key"))?;
        if !secret_equal(&supplied_key, &proj.value().1) {
            return Err(ApiError(StatusCode::UNAUTHORIZED, "invalid ingest key"));
        }
        Ok(pid)
    }
}

async fn ingest_otlp_logs(
    app: App,
    project: Option<String>,
    query: HashMap<String, String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let project_id = match resolve_otlp_project(&app, project, &query, &headers) {
        Ok(pid) => pid,
        Err(err) => return err.into_response(),
    };
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let is_json = content_type.to_ascii_lowercase().contains("json");

    let Ok(decode_slot) = app.decode_slots.clone().acquire_owned().await else {
        return ApiError::unavailable().into_response();
    };
    let logs = match tokio::task::spawn_blocking(move || {
        let _slot = decode_slot;
        oxi_ingest::otlp::decode_otlp_logs(&body, &encoding, &content_type)
    })
    .await
    {
        Ok(Ok(l)) => l,
        Ok(Err(e)) => return ApiError(StatusCode::BAD_REQUEST, e.0).into_response(),
        Err(_) => return ApiError::unavailable().into_response(),
    };

    if let Err(apm::ApmOverload) = app.apm.record_logs(project_id, logs) {
        return rate_limited_transactions_response();
    }

    if is_json {
        (StatusCode::OK, Json(json!({"partialSuccess":{}}))).into_response()
    } else {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/x-protobuf")],
            oxi_ingest::otlp::encode_otlp_logs_response_proto(0),
        )
            .into_response()
    }
}

async fn ingest_otlp_traces(
    app: App,
    project: Option<String>,
    query: HashMap<String, String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let project_id = match resolve_otlp_project(&app, project, &query, &headers) {
        Ok(pid) => pid,
        Err(err) => return err.into_response(),
    };

    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let is_json = content_type.to_ascii_lowercase().contains("json");

    let Ok(decode_slot) = app.decode_slots.clone().acquire_owned().await else {
        return ApiError::unavailable().into_response();
    };
    let decoded = match tokio::task::spawn_blocking(move || {
        let _slot = decode_slot;
        oxi_ingest::otlp::decode_otlp_trace_batch(&body, &encoding, &content_type)
    })
    .await
    {
        Ok(Ok(d)) => d,
        Ok(Err(e)) => return ApiError(StatusCode::BAD_REQUEST, e.0).into_response(),
        Err(_) => return ApiError::unavailable().into_response(),
    };

    if !decoded.events.is_empty() {
        let forward_payload = app.forwarder.as_ref().map(|_| decoded.events.clone());
        match app.inbox.enqueue_project(project_id, decoded.events).await {
            Ok(_) => {
                if let (Some(fwd), Some(events)) = (app.forwarder.as_ref(), forward_payload) {
                    fwd.forward(events);
                }
            }
            Err(inbox::Failure::Capacity) => {
                return ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ingest queue capacity exhausted",
                )
                .into_response();
            }
            Err(inbox::Failure::Storage) => return ApiError::unavailable().into_response(),
        }
    }

    if !decoded.spans.is_empty()
        && let Err(apm::ApmOverload) = app.otlp_assembler.ingest_spans(project_id, decoded.spans)
    {
        return rate_limited_transactions_response();
    }

    if is_json {
        (StatusCode::OK, Json(json!({"partialSuccess":{}}))).into_response()
    } else {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/x-protobuf")],
            oxi_ingest::otlp::encode_otlp_response_proto(0),
        )
            .into_response()
    }
}

async fn store_endpoint(
    State(app): State<App>,
    Path(project): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let Some(proj) = app.projects.get(&project) else {
        return Err(ApiError(StatusCode::NOT_FOUND, "unknown project"));
    };
    let (project_id, expected_key) = proj.value().clone();
    drop(proj);
    authorize_ingest(&project, &query, &headers, None, &expected_key)?;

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
    let event = tokio::task::spawn_blocking(move || {
        let _slot = decode_slot;
        oxi_ingest::decode_store(&body, &encoding)
    })
    .await
    .map_err(|_| ApiError::unavailable())?
    .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e.0))?;

    if let Some(id) = event.get("event_id")
        && !oxi_catalog::valid_event_id(id)
    {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid event_id"));
    }

    let forward_payload = app.forwarder.as_ref().map(|_| vec![event.clone()]);
    let result = app
        .inbox
        .enqueue_project(project_id, vec![event])
        .await
        .map_err(|e| match e {
            inbox::Failure::Capacity => ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "ingest queue capacity exhausted",
            ),
            inbox::Failure::Storage => ApiError::unavailable(),
        })?;
    if let (Some(fwd), Some(events)) = (app.forwarder.as_ref(), forward_payload) {
        fwd.forward(events);
    }
    Ok(Json(json!({"id": result.event_ids.first()})))
}

#[derive(Deserialize)]
struct Page {
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    offset: usize,
    project_id: Option<i64>,
    status: Option<String>,
    category: Option<String>,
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
    let query = IssueListQuery {
        project_id: page.project_id,
        status: page.status.filter(|s| !s.is_empty()),
        category: page.category.filter(|s| !s.is_empty()),
        limit: page.limit,
        offset: page.offset,
    };
    Ok(Json(app.db(move |s| s.issues_filtered(&query)).await?))
}

#[derive(Deserialize)]
struct UpdateIssueStatusReq {
    status: String,
}

async fn update_issue_status(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<UpdateIssueStatusReq>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !matches!(req.status.as_str(), "unresolved" | "resolved" | "ignored") {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid issue status"));
    }
    app.db(move |s| s.update_issue_status(&id, &req.status))
        .await?
        .map(Json)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "issue not found"))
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

async fn list_projects(
    State(app): State<App>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let items = app.db(|s| s.projects()).await?;
    Ok(Json(json!({"items": items})))
}

#[derive(Deserialize)]
struct CreateProjectReq {
    slug: String,
    #[serde(default)]
    name: String,
    base_url: Option<String>,
    endpoint_naming: Option<String>,
}

async fn create_project(
    State(app): State<App>,
    headers: HeaderMap,
    Json(req): Json<CreateProjectReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let parsed_naming = match req
        .endpoint_naming
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(oxi_ingest::EndpointNaming::parse(raw).ok_or(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid endpoint_naming (expected 'handler' or 'route')",
        ))?),
        None => None,
    };
    let slug = req.slug;
    let name = req.name;
    let naming_arg = parsed_naming.map(|n| n.as_str().to_owned());
    let project = app
        .db(move |s| s.create_project_with_naming(&slug, &name, naming_arg.as_deref()))
        .await
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid or duplicate project"))?;
    app.projects.insert(
        project.id.to_string(),
        (project.id, project.ingest_key.clone()),
    );
    app.projects.insert(
        project.slug.clone(),
        (project.id, project.ingest_key.clone()),
    );
    app.ingest_keys
        .insert(project.ingest_key.clone(), project.id);
    app.project_naming.insert(
        project.id,
        oxi_ingest::EndpointNaming::parse(&project.endpoint_naming).unwrap_or_default(),
    );
    let dsn = req.base_url.and_then(|base| {
        let mut url = url::Url::parse(&base).ok()?;
        url.set_username(&project.ingest_key).ok()?;
        url.set_path(&format!("/{}", project.id));
        Some(url.to_string())
    });
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "project": project,
            "dsn": dsn,
        })),
    ))
}

#[derive(Deserialize)]
struct UpdateProjectReq {
    name: Option<String>,
    endpoint_naming: Option<String>,
}

async fn update_project(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<UpdateProjectReq>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if let Some(raw) = req.endpoint_naming.as_deref()
        && oxi_ingest::EndpointNaming::parse(raw).is_none()
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid endpoint_naming (expected 'handler' or 'route')",
        ));
    }
    let name = req.name;
    let naming = req.endpoint_naming;
    let updated = app
        .db(move |s| s.update_project(&id, name.as_deref(), naming.as_deref()))
        .await?
        .ok_or(ApiError(StatusCode::NOT_FOUND, "project not found"))?;
    let parsed_naming =
        oxi_ingest::EndpointNaming::parse(&updated.endpoint_naming).unwrap_or_default();
    app.project_naming.insert(updated.id, parsed_naming);
    Ok(Json(json!({ "project": updated })))
}

fn default_project_id() -> i64 {
    1
}

fn now_ms_u64() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Deserialize)]
struct EndpointsQueryParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    #[serde(default = "default_op_class")]
    op_class: String,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    #[serde(default = "default_sort")]
    sort: String,
    #[serde(default = "default_limit")]
    limit: usize,
}
fn default_op_class() -> String {
    "all".into()
}
fn default_sort() -> String {
    "impact".into()
}

async fn apm_endpoints(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<EndpointsQueryParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=100).contains(&q.limit) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 3_600_000);
    let query = EndpointListQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        op_class: q.op_class,
        since_ms,
        until_ms,
        sort: q.sort,
        limit: q.limit,
    };
    Ok(Json(app.db(move |s| s.apm_endpoints(&query)).await?))
}

#[derive(Deserialize)]
struct EndpointDetailParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    transaction: String,
    segment: Option<String>,
    latency_range: Option<String>,
    node_id: Option<usize>,
    depth: Option<usize>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
}

async fn apm_endpoint_detail(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<EndpointDetailParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let range = validate_latency_range_param(q.latency_range.as_deref().unwrap_or("full"))
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid latency_range"))?;
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 3_600_000);
    let query = EndpointDetailQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        transaction_name: q.transaction,
        since_ms,
        until_ms,
    };
    let segment = q.segment.filter(|s| !s.is_empty());
    let has_node_id = q.node_id.is_some();
    let opts = AggregateTraceOptions {
        latency_range: range.to_owned(),
        node_id: q.node_id,
        depth: q.depth.unwrap_or(2).clamp(1, 6),
    };
    app.db(move |s| s.apm_endpoint_detail_with_options(&query, segment.as_deref(), &opts))
        .await
        .map_err(|err| {
            if matches!(err, ApiError(StatusCode::INTERNAL_SERVER_ERROR, _)) && has_node_id {
                ApiError(StatusCode::NOT_FOUND, "trace node not found")
            } else {
                err
            }
        })?
        .map(Json)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "endpoint not found"))
}

#[derive(Deserialize)]
struct TraceNodeParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    transaction: String,
    segment: Option<String>,
    latency_range: Option<String>,
    node_id: usize,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
}

async fn apm_endpoint_trace_node(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<TraceNodeParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let range = validate_latency_range_param(q.latency_range.as_deref().unwrap_or("full"))
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid latency_range"))?;
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 3_600_000);
    let query = TraceNodeDetailQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        transaction_name: q.transaction,
        segment: q.segment.filter(|s| !s.is_empty()),
        latency_range: range.to_owned(),
        node_id: q.node_id,
        since_ms,
        until_ms,
    };
    app.db(move |s| s.apm_endpoint_trace_node(&query))
        .await?
        .map(Json)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "trace node not found"))
}

#[derive(Deserialize)]
struct NPlusOneParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn apm_n_plus_one(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<NPlusOneParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=100).contains(&q.limit) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 3_600_000);
    let env = q.environment.filter(|s| !s.is_empty());
    Ok(Json(
        app.db(move |s| {
            s.apm_n_plus_one(q.project_id, env.as_deref(), since_ms, until_ms, q.limit)
        })
        .await?,
    ))
}

async fn apm_trace(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    app.db(move |s| s.apm_trace(&id))
        .await?
        .map(Json)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "trace not found"))
}

async fn apm_flush(State(app): State<App>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let stats = app
        .apm
        .flush_now()
        .await
        .map_err(|_| ApiError::unavailable())?;
    Ok(Json(json!(stats)))
}

#[derive(Deserialize)]
struct ApmTrendsParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    transaction: Option<String>,
    segment: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    bucket_minutes: Option<i64>,
}

async fn apm_trends(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<ApmTrendsParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 6 * 3_600_000);
    let query = oxi_catalog::apm::LatencyTrendsQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        transaction_name: q.transaction.filter(|s| !s.is_empty()),
        segment: q.segment.filter(|s| !s.is_empty()),
        since_ms,
        until_ms,
        bucket_minutes: q.bucket_minutes,
    };
    Ok(Json(app.db(move |s| s.apm_latency_trends(&query)).await?))
}

#[derive(Deserialize)]
struct DeploysParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn list_deploys(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<DeploysParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=100).contains(&q.limit) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 7 * 86_400_000);
    let query = oxi_catalog::apm::DeployListQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        since_ms,
        until_ms,
        limit: q.limit,
    };
    Ok(Json(app.db(move |s| s.list_deploys(&query)).await?))
}

#[derive(Deserialize)]
struct RecordDeployBody {
    project_id: Option<i64>,
    #[serde(default)]
    environment: String,
    release: String,
    deployed_at_ms: Option<i64>,
    git_sha: Option<String>,
    description: Option<String>,
}

async fn record_deploy(
    State(app): State<App>,
    headers: HeaderMap,
    Json(body): Json<RecordDeployBody>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let project_id = if read_auth(&headers, &app.keys.api_token).is_ok() {
        body.project_id.unwrap_or(1)
    } else {
        let key = headers
            .get("x-oxiscope-key")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .map(str::trim)
            })
            .ok_or(ApiError(
                StatusCode::UNAUTHORIZED,
                "API bearer token or ingest key required",
            ))?;
        let resolved_pid = app
            .ingest_keys
            .get(key)
            .map(|r| *r.value())
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "invalid key"))?;
        if let Some(req_pid) = body.project_id
            && req_pid != resolved_pid
        {
            return Err(ApiError(StatusCode::UNAUTHORIZED, "project key mismatch"));
        }
        resolved_pid
    };

    if body.release.trim().is_empty() || body.release.trim().len() > 128 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "release must be 1..=128 chars",
        ));
    }
    let input = oxi_catalog::apm::RecordDeployInput {
        project_id,
        environment: body.environment,
        release_name: body.release,
        deployed_at_ms: body.deployed_at_ms,
        git_sha: body.git_sha,
        description: body.description,
    };
    let created = app.db(move |s| s.record_deploy(&input)).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[derive(Deserialize)]
struct ReleasesParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn releases(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<ReleasesParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=100).contains(&q.limit) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 86_400_000);
    let env = q.environment.filter(|s| !s.is_empty());
    Ok(Json(
        app.db(move |s| {
            s.release_health(q.project_id, env.as_deref(), since_ms, until_ms, q.limit)
        })
        .await?,
    ))
}

#[derive(Deserialize)]
struct MonitorsParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn monitors(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<MonitorsParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=100).contains(&q.limit) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    let env = q.environment.filter(|s| !s.is_empty());
    Ok(Json(
        app.db(move |s| s.cron_monitors(q.project_id, env.as_deref(), q.limit))
            .await?,
    ))
}

async fn issue_context(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    app.db(move |s| s.issue_context(&id))
        .await?
        .map(Json)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "issue not found"))
}

#[derive(Deserialize)]
struct DiagnoseParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    window_minutes: Option<i64>,
}

async fn diagnose(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<DiagnoseParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let win_ms = q.window_minutes.unwrap_or(60).clamp(1, 43200) * 60_000;
    let since_ms = q.since_ms.unwrap_or(until_ms - win_ms);
    let query = DiagnoseQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        since_ms,
        until_ms,
    };
    Ok(Json(app.db(move |s| s.diagnose(&query)).await?))
}

#[derive(Deserialize)]
struct LogsQueryParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    service: Option<String>,
    level: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    pattern: Option<String>,
    search: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default)]
    offset: usize,
}

async fn logs_query(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<LogsQueryParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=200).contains(&q.limit) || q.offset > 1_000_000 {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 3_600_000);
    let query = LogListQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        service_name: q.service.filter(|s| !s.is_empty()),
        level: q.level.filter(|s| !s.is_empty()),
        trace_id: q.trace_id.filter(|s| !s.is_empty()),
        span_id: q.span_id.filter(|s| !s.is_empty()),
        pattern_fingerprint: q.pattern.filter(|s| !s.is_empty()),
        search: q.search.filter(|s| !s.is_empty()),
        since_ms,
        until_ms,
        limit: q.limit,
        offset: q.offset,
    };
    app.db(move |s| s.query_logs(&query)).await.map(Json)
}

#[derive(Deserialize)]
struct LogPatternsParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    service: Option<String>,
    level: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    #[serde(default = "default_limit")]
    limit: usize,
}

async fn logs_patterns(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<LogPatternsParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    if !(1..=100).contains(&q.limit) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid pagination"));
    }
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 3_600_000);
    let query = LogPatternQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        service_name: q.service.filter(|s| !s.is_empty()),
        level: q.level.filter(|s| !s.is_empty()),
        since_ms,
        until_ms,
        limit: q.limit,
    };
    Ok(Json(app.db(move |s| s.log_patterns(&query)).await?))
}

#[derive(Deserialize)]
struct LogStatsParams {
    #[serde(default = "default_project_id")]
    project_id: i64,
    environment: Option<String>,
    service: Option<String>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
}

async fn logs_stats(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<LogStatsParams>,
) -> Result<Json<Value>, ApiError> {
    read_auth(&headers, &app.keys.api_token)?;
    let now = now_ms_u64();
    let until_ms = q.until_ms.unwrap_or(now);
    let since_ms = q.since_ms.unwrap_or(until_ms - 3_600_000);
    let query = LogStatsQuery {
        project_id: q.project_id,
        environment: q.environment.filter(|s| !s.is_empty()),
        service_name: q.service.filter(|s| !s.is_empty()),
        since_ms,
        until_ms,
    };
    Ok(Json(app.db(move |s| s.log_stats(&query)).await?))
}

fn default_service_name() -> String {
    "app".into()
}
fn default_env_name() -> String {
    "production".into()
}
fn default_log_level() -> String {
    "info".into()
}

#[derive(Deserialize)]
struct CliLogsIngestReq {
    project_id: Option<i64>,
    #[serde(default = "default_service_name")]
    service: String,
    #[serde(default = "default_env_name")]
    environment: String,
    release: Option<String>,
    #[serde(default = "default_log_level")]
    level: String,
    trace_id: Option<String>,
    #[serde(default)]
    lines: Vec<String>,
    #[serde(default)]
    logs: Vec<oxi_ingest::logs::ExtractedLog>,
}

async fn cli_logs_ingest(
    State(app): State<App>,
    headers: HeaderMap,
    Json(req): Json<CliLogsIngestReq>,
) -> Result<Json<Value>, ApiError> {
    let project_id = if read_auth(&headers, &app.keys.api_token).is_ok() {
        req.project_id.unwrap_or(1)
    } else if let Some(key) = extract_otlp_key(&HashMap::new(), &headers)
        && let Some(pid) = app.ingest_keys.get(&key).map(|r| *r.value())
    {
        pid
    } else {
        return Err(ApiError(StatusCode::UNAUTHORIZED, "unauthorized"));
    };

    let now_ms = now_ms_u64();
    let defaults = oxi_ingest::logs::CliLogDefaults {
        service_name: req.service,
        environment: req.environment,
        release_name: req.release,
        default_level: req.level,
        trace_id: req.trace_id,
    };
    let mut batch = Vec::with_capacity((req.lines.len() + req.logs.len()).min(4096));
    for line in req.lines.into_iter().take(4096) {
        if let Some(parsed) = oxi_ingest::logs::parse_cli_log_line(&line, &defaults, now_ms) {
            batch.push(parsed);
        }
    }
    for log in req.logs {
        if batch.len() >= 4096 {
            break;
        }
        batch.push(log);
    }
    Ok(Json(
        app.db(move |s| s.ingest_logs(project_id, &batch)).await?,
    ))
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
