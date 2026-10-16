use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use oxi_catalog::Store;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn queue_status(app: &axum::Router, token: &str) -> Value {
    let response = app
        .clone()
        .oneshot(
            Request::get("/api/v1/queue")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 10000).await.unwrap()).unwrap()
}

async fn wait_for_indexing(app: &axum::Router, token: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let stats = queue_status(app, token).await;
            let pending = stats["pending_events"]
                .as_u64()
                .expect("pending event count");
            if pending == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("durably received events must become queryable");
}

#[tokio::test]
async fn ingest_auth_dedup_read_auth_and_cors() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());
    let body = format!(
        "{{}}\n{{\"type\":\"event\"}}\n{}",
        json!({"event_id":"11111111111141118111111111111111","message":"boom"})
    );
    let res = app
        .clone()
        .oneshot(
            Request::post("/api/1/envelope/")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    for accepted in [1, 0] {
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .header("origin", "http://localhost:3000")
                    .body(Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()["access-control-allow-origin"], "*");
        let v: Value =
            serde_json::from_slice(&to_bytes(res.into_body(), 10000).await.unwrap()).unwrap();
        assert_eq!(v["accepted"], accepted);
        assert_eq!(v["duplicates"], 1 - accepted);
    }
    wait_for_indexing(&app, &keys.api_token).await;
    let res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/issues")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    let res = app
        .oneshot(
            Request::get("/api/v1/issues")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let v: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 10000).await.unwrap()).unwrap();
    assert_eq!(v["items"][0]["count"], 1);
}

#[tokio::test]
async fn compressed_envelope_dsn_and_conflicting_auth() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());
    let body = format!(
        "{}\n{{\"type\":\"event\"}}\n{{\"message\":\"gzip\"}}",
        json!({"dsn":format!("http://{}@localhost/1",keys.ingest_key)})
    );
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(body.as_bytes()).unwrap();
    let body = gzip.finish().unwrap();
    let res = app
        .clone()
        .oneshot(
            Request::post("/api/1/envelope/")
                .header("content-encoding", "gzip")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let res = app
        .oneshot(
            Request::post("/api/1/envelope/?sentry_key=wrong")
                .header("content-encoding", "gzip")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn http_contract_rejects_bad_input_and_exposes_only_public_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());
    for path in ["/", "/health/live", "/health/ready", "/api/v1/capabilities"] {
        let res = app
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
    let req = Request::builder()
        .method("OPTIONS")
        .uri("/api/1/envelope/")
        .header("origin", "http://localhost:3000")
        .header("access-control-request-method", "POST")
        .header(
            "access-control-request-headers",
            "content-type,x-sentry-auth",
        )
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["access-control-allow-origin"], "*");
    for (project, body, status) in [
        ("2", "{}", StatusCode::NOT_FOUND),
        ("1", "broken", StatusCode::BAD_REQUEST),
        (
            "1",
            "{}\n{\"type\":\"event\"}\n{\"event_id\":\"11111111111141118111111111111111-\"}",
            StatusCode::BAD_REQUEST,
        ),
        (
            "1",
            "{}\n{\"type\":\"event\"}\n{\"event_id\":\"bad\"}",
            StatusCode::BAD_REQUEST,
        ),
        (
            "1",
            "{}\n{\"type\":\"event\"}\n{\"event_id\":1}",
            StatusCode::BAD_REQUEST,
        ),
        ("1", "{\"dsn\":42}", StatusCode::UNAUTHORIZED),
        (
            "1",
            "{\"dsn\":\"http://key@localhost/2\"}",
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let res = app
            .clone()
            .oneshot(
                Request::post(format!(
                    "/api/{project}/envelope/?sentry_key={}",
                    keys.ingest_key
                ))
                .body(Body::from(body))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), status, "{body}");
    }
    let res = app
        .clone()
        .oneshot(
            Request::post("/api/1/envelope/")
                .body(Body::from(vec![0; oxi_ingest::MAX_BODY + 1]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    for auth in ["bad prefix", "Sentry sentry_version=7"] {
        let res = app
            .clone()
            .oneshot(
                Request::post("/api/1/envelope/")
                    .header("x-sentry-auth", auth)
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }
    let res = app
        .clone()
        .oneshot(
            Request::post("/api/1/envelope/")
                .header(
                    "x-sentry-auth",
                    format!("Sentry sentry_version=7, sentry_key={}", keys.ingest_key),
                )
                .body(Body::from(
                    "{}\n{\"type\":\"event\"}\n{\"message\":\"event\"}",
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let v: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 10000).await.unwrap()).unwrap();
    let id = v["id"].as_str().unwrap();
    wait_for_indexing(&app, &keys.api_token).await;
    let paths = [
        (format!("/api/v1/events/{id}"), StatusCode::OK),
        ("/api/v1/events/missing".into(), StatusCode::NOT_FOUND),
        ("/api/v1/issues/missing".into(), StatusCode::NOT_FOUND),
        ("/api/v1/issues?limit=0".into(), StatusCode::BAD_REQUEST),
    ];
    for (path, status) in paths {
        let res = app
            .clone()
            .oneshot(
                Request::get(path)
                    .header("authorization", format!("Bearer {}", keys.api_token))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), status);
    }
}

#[tokio::test]
async fn errors_have_machine_readable_codes_including_framework_rejections() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let token = store.credentials().unwrap().api_token;
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());
    for (method, path, body, status, code) in [
        ("GET", "/missing", Body::empty(), 404, "not_found"),
        (
            "POST",
            "/api/v1/issues",
            Body::empty(),
            405,
            "method_not_allowed",
        ),
        (
            "GET",
            "/api/v1/issues?limit=abc",
            Body::empty(),
            400,
            "invalid_request",
        ),
        (
            "POST",
            "/api/1/envelope/",
            Body::from(vec![0; oxi_ingest::MAX_BODY + 1]),
            413,
            "payload_too_large",
        ),
    ] {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("authorization", format!("Bearer {token}"))
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status().as_u16(), status);
        assert_eq!(res.headers()["content-type"], "application/json");
        let value: Value =
            serde_json::from_slice(&to_bytes(res.into_body(), 65536).await.unwrap()).unwrap();
        assert_eq!(value["code"], code);
        assert_eq!(value["retryable"], false);
        assert!(value["error"].is_string());
        assert!(!value.to_string().contains(&token));
    }
}

#[tokio::test]
async fn queue_status_requires_read_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());
    for token in [None, Some(keys.ingest_key.as_str()), Some("invalid")] {
        let mut request = Request::get("/api/v1/queue");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    let stats = queue_status(&app, &keys.api_token).await;
    assert_eq!(stats["pending_events"], 0);
    assert_eq!(stats["index_batch_bytes"], 4194304);
    assert_eq!(stats["index_delay_ms"], 10);
    assert_eq!(stats["index_catch_up"], false);
    assert!(!stats.to_string().contains(&keys.api_token));
    assert!(!stats.to_string().contains(&keys.ingest_key));
}

#[tokio::test]
async fn queue_status_reports_effective_indexing_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_config(
            store,
            oxi_server::IngestConfig {
                max_pending_bytes: 32768,
                index_batch_bytes: 4096,
                index_delay: std::time::Duration::from_millis(123),
                index_catch_up: true,
            },
        )
        .unwrap(),
    );
    let stats = queue_status(&app, &keys.api_token).await;
    assert_eq!(stats["max_pending_bytes"], 32768);
    assert_eq!(stats["index_batch_bytes"], 4096);
    assert_eq!(stats["index_delay_ms"], 123);
    assert_eq!(stats["index_catch_up"], true);
}

#[tokio::test]
async fn acknowledged_event_survives_restart_before_indexing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_config(
            store,
            oxi_server::IngestConfig {
                index_delay: std::time::Duration::from_secs(60),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let id = "22222222222242228222222222222222";
    let envelope = format!(
        "{{}}\n{{\"type\":\"event\"}}\n{}",
        json!({"event_id":id,"message":"durable before indexing"})
    );
    let response = app
        .clone()
        .oneshot(
            Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                .body(Body::from(envelope))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let receipt: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 10000).await.unwrap()).unwrap();
    assert_eq!(receipt["accepted"], 1);
    assert_eq!(receipt["queued"], true);
    assert_eq!(receipt["durability"], "sqlite_wal_full");
    assert_eq!(
        queue_status(&app, &keys.api_token).await["pending_events"],
        1
    );
    let event_request = || {
        Request::get(format!("/api/v1/events/{id}"))
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap()
    };
    let response = app.clone().oneshot(event_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    drop(app);

    let store = Store::open(dir.path()).unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());
    wait_for_indexing(&app, &keys.api_token).await;
    let response = app.oneshot(event_request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let event: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 10000).await.unwrap()).unwrap();
    assert_eq!(event["event_id"], id);
    assert_eq!(event["message"], "durable before indexing");
}
