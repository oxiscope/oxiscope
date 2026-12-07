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

#[tokio::test]
async fn sentry_apm_transactions_n_plus_one_projects_store_ui_and_trace_linking() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());

    // UI endpoint serves HTML
    let ui = app
        .clone()
        .oneshot(Request::get("/ui").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ui.status(), StatusCode::OK);
    assert!(
        ui.headers()["content-type"]
            .to_str()
            .unwrap()
            .contains("text/html")
    );

    // Create project 2 via API
    let created = app
        .clone()
        .oneshot(
            Request::post("/api/v1/projects")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"slug":"rails-shop","name":"Rails Shop","base_url":"http://localhost:8080"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let created_json: Value =
        serde_json::from_slice(&to_bytes(created.into_body(), 10000).await.unwrap()).unwrap();
    let p2_key = created_json["project"]["ingest_key"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(created_json["dsn"].as_str().unwrap().ends_with("/2"));

    // Legacy /store/ endpoint with Authorization: Sentry header
    let store_res = app
        .clone()
        .oneshot(
            Request::post("/api/2/store/")
                .header(
                    "authorization",
                    format!("Sentry sentry_version=7, sentry_secret=ignored, sentry_key={p2_key}"),
                )
                .body(Body::from(
                    json!({
                        "event_id": "44444444444444448444444444444444",
                        "message": "CheckoutGatewayError: timeout",
                        "contexts": {"trace": {"trace_id": "1234567890abcdef1234567890abcdef"}}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(store_res.status(), StatusCode::OK);

    // Transaction envelope without trailing slash + N+1 spans + shared trace_id
    let mut spans = Vec::new();
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    for i in 0..6 {
        let s = now_s - 0.100 + (i as f64) * 0.010;
        spans.push(json!({
            "op": "db.sql.active_record",
            "description": format!("SELECT \"products\".* FROM \"products\" WHERE \"products\".\"id\" = {}", i + 1),
            "start_timestamp": s,
            "timestamp": s + 0.005,
            "data": {"filepath": "app/controllers/orders_controller.rb", "lineno": 22}
        }));
    }
    let tx_id = "55555555555545558555555555555555";
    let env_body = format!(
        "{{\"event_id\":\"{tx_id}\"}}\n{{\"type\":\"transaction\"}}\n{}",
        json!({
            "event_id": tx_id,
            "type": "transaction",
            "transaction": "OrdersController#show",
            "environment": "production",
            "start_timestamp": now_s - 0.100,
            "timestamp": now_s,
            "contexts": {
                "trace": {
                    "trace_id": "1234567890abcdef1234567890abcdef",
                    "op": "http.server",
                    "status": "internal_error"
                }
            },
            "spans": spans
        })
    );
    let tx_res = app
        .clone()
        .oneshot(
            Request::post("/api/2/envelope")
                .header(
                    "x-sentry-auth",
                    format!("Sentry sentry_key={p2_key}, sentry_version=7"),
                )
                .body(Body::from(env_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tx_res.status(), StatusCode::OK);
    let tx_ack: Value =
        serde_json::from_slice(&to_bytes(tx_res.into_body(), 10000).await.unwrap()).unwrap();
    assert_eq!(tx_ack["transactions_accepted"], 1);

    wait_for_indexing(&app, &keys.api_token).await;
    let flush_res = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(flush_res.status(), StatusCode::OK);

    let endpoints = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/endpoints?project_id=2")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(endpoints.status(), StatusCode::OK);
    let endpoints_json: Value =
        serde_json::from_slice(&to_bytes(endpoints.into_body(), 20000).await.unwrap()).unwrap();
    assert_eq!(
        endpoints_json["items"][0]["transaction"],
        "OrdersController#show"
    );
    assert_eq!(endpoints_json["items"][0]["n_plus_one_count"], 1);

    let detail = app
        .clone()
        .oneshot(
            Request::get(
                "/api/v1/apm/endpoints/detail?project_id=2&transaction=OrdersController%23show",
            )
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(detail.status(), StatusCode::OK);

    let n1 = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/n-plus-one?project_id=2")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let n1_json: Value =
        serde_json::from_slice(&to_bytes(n1.into_body(), 20000).await.unwrap()).unwrap();
    assert_eq!(n1_json["items"][0]["n_plus_one_tx_count"], 1);

    let trace = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/apm/traces/{tx_id}"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trace.status(), StatusCode::OK);
    let trace_json: Value =
        serde_json::from_slice(&to_bytes(trace.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(trace_json["linked_errors"].as_array().unwrap().len(), 1);
    assert_eq!(
        trace_json["linked_errors"][0]["title"],
        "CheckoutGatewayError: timeout"
    );
}

#[tokio::test]
async fn apm_overload_returns_429_rate_limits_while_errors_still_succeed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_configs(
            store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                max_active_endpoints: 16,
                flush_interval: std::time::Duration::from_secs(60),
                ..Default::default()
            },
        )
        .unwrap(),
    );

    // Fill APM map up to hard cap (16 * 4 = 64 unique keys: unique environment/tx pairs)
    for i in 0..64 {
        let env = format!(
            "{{}}\n{{\"type\":\"transaction\"}}\n{}",
            json!({
                "transaction": format!("Ep{i}#index"),
                "environment": format!("env-{i}"),
                "start_timestamp": 1764974880.0,
                "timestamp": 1764974880.01,
                "spans": []
            })
        );
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(env))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    // 65th transaction triggers 429 X-Sentry-Rate-Limits
    let res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                .body(Body::from(
                    "{}\n{\"type\":\"transaction\"}\n{\"transaction\":\"Overflow#run\",\"spans\":[]}",
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        res.headers()["x-sentry-rate-limits"],
        "60:transaction:project"
    );

    // Error events STILL succeed under APM overload!
    let err_res = app
        .oneshot(
            Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                .body(Body::from(
                    "{}\n{\"type\":\"event\"}\n{\"message\":\"critical error during apm burst\"}",
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_res.status(), StatusCode::OK);
}

#[tokio::test]
async fn error_forwarder_mirrors_errors_to_upstream_sentry_dsn() {
    let upstream_dir = tempfile::tempdir().unwrap();
    let upstream_store = Store::open(upstream_dir.path()).unwrap();
    let upstream_keys = upstream_store.credentials().unwrap();
    let upstream_app = oxi_server::router(oxi_server::App::new(upstream_store).unwrap());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream_app).await;
    });

    let primary_dir = tempfile::tempdir().unwrap();
    let primary_store = Store::open(primary_dir.path()).unwrap();
    let primary_keys = primary_store.credentials().unwrap();
    let upstream_dsn = format!(
        "http://{}@127.0.0.1:{}/1",
        upstream_keys.ingest_key,
        addr.port()
    );
    let primary_app = oxi_server::router(
        oxi_server::App::with_configs(
            primary_store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                forward_errors_dsn: Some(upstream_dsn),
                ..Default::default()
            },
        )
        .unwrap(),
    );

    let event_id = "66666666666646668666666666666666";
    let res = primary_app
        .clone()
        .oneshot(
            Request::post(format!(
                "/api/1/envelope/?sentry_key={}",
                primary_keys.ingest_key
            ))
            .body(Body::from(format!(
                "{{}}\n{{\"type\":\"event\"}}\n{}",
                json!({"event_id": event_id, "message": "forwarded error"})
            )))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    wait_for_indexing(&primary_app, &primary_keys.api_token).await;

    let client = reqwest::Client::new();
    let upstream_event = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let r = client
                .get(format!(
                    "http://127.0.0.1:{}/api/v1/events/{event_id}",
                    addr.port()
                ))
                .bearer_auth(&upstream_keys.api_token)
                .send()
                .await
                .unwrap();
            if r.status() == reqwest::StatusCode::OK {
                let bytes = r.bytes().await.unwrap();
                break serde_json::from_slice::<Value>(&bytes).unwrap();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("forwarded error must appear in upstream store");
    assert_eq!(upstream_event["message"], "forwarded error");
    upstream_handle.abort();
}

#[tokio::test]
async fn tunnel_otlp_sessions_check_ins_regression_and_webhook_alerts() {
    use axum::Router;
    use axum::routing::post;
    use std::sync::{Arc, Mutex};

    let alerts: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let alerts_sink = alerts.clone();
    let webhook_app = Router::new().route(
        "/hook",
        post(move |axum::Json(payload): axum::Json<Value>| {
            let sink = alerts_sink.clone();
            async move {
                sink.lock().unwrap().push(payload);
                StatusCode::OK
            }
        }),
    );
    let wh_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wh_addr = wh_listener.local_addr().unwrap();
    let wh_handle = tokio::spawn(async move {
        let _ = axum::serve(wh_listener, webhook_app).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path()).unwrap();
    let web_proj = store.create_project("nextjs-web", "Next.js Web").unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_configs(
            store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                alert_webhook_url: Some(format!("http://127.0.0.1:{}/hook", wh_addr.port())),
                ..Default::default()
            },
        )
        .unwrap(),
    );

    // 1. Browser / Next.js tunnel with pageload transaction + session item
    let tunnel_body = format!(
        "{}\n{}\n{}\n{}\n{}",
        json!({"dsn": format!("http://{}@localhost/{}", web_proj.ingest_key, web_proj.id)}),
        json!({"type": "transaction"}),
        json!({
            "event_id": "77777777777747778777777777777771",
            "platform": "javascript",
            "transaction": "/products/[id]",
            "environment": "production",
            "release": "nextjs-web@3.0.0",
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.095,
            "contexts": {"trace": {"op": "pageload", "status": "ok"}},
            "spans": [
                {"op": "ui.react.mount", "description": "ProductDetail", "start_timestamp": 1764974880.020, "timestamp": 1764974880.055},
                {"op": "fetch", "description": "GET /api/products", "start_timestamp": 1764974880.055, "timestamp": 1764974880.080}
            ]
        }),
        json!({"type": "session"}),
        json!({"init": true, "status": "ok", "attrs": {"release": "nextjs-web@3.0.0", "environment": "production"}})
    );
    let res = app
        .clone()
        .oneshot(
            Request::post("/api/tunnel")
                .body(Body::from(tunnel_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // 2. Sidekiq / Rails check_in + OTLP JSON trace on /v1/traces with N+1 SQL & exception
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let now_ns = now_s * 1_000_000_000;
    let otlp_json = json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "nextjs-api"}},
                {"key": "telemetry.sdk.language", "value": {"stringValue": "nodejs"}},
                {"key": "service.version", "value": {"stringValue": "nextjs-web@3.0.0"}}
            ]},
            "scopeSpans": [{
                "spans": [
                    {
                        "traceId": "ccccddddccccddddccccddddccccdddd",
                        "spanId": "1111111111111111",
                        "name": "GET /api/orders",
                        "kind": 2,
                        "startTimeUnixNano": now_ns.to_string(),
                        "endTimeUnixNano": (now_ns + 90_000_000).to_string(),
                        "attributes": [
                            {"key": "http.request.method", "value": {"stringValue": "GET"}},
                            {"key": "http.route", "value": {"stringValue": "/api/orders"}}
                        ],
                        "events": [{
                            "timeUnixNano": (now_ns + 80_000_000).to_string(),
                            "name": "exception",
                            "attributes": [
                                {"key": "exception.type", "value": {"stringValue": "OtelOrdersError"}},
                                {"key": "exception.message", "value": {"stringValue": "pool exhausted"}}
                            ]
                        }],
                        "status": {"code": 2}
                    },
                    {"traceId": "ccccddddccccddddccccddddccccdddd", "spanId": "2222222222222221", "parentSpanId": "1111111111111111", "name": "SELECT", "kind": 3, "startTimeUnixNano": (now_ns + 5_000_000).to_string(), "endTimeUnixNano": (now_ns + 6_000_000).to_string(), "attributes": [{"key": "db.system", "value": {"stringValue": "postgresql"}}, {"key": "db.query.text", "value": {"stringValue": "SELECT * FROM items WHERE id = 1"}}]},
                    {"traceId": "ccccddddccccddddccccddddccccdddd", "spanId": "2222222222222222", "parentSpanId": "1111111111111111", "name": "SELECT", "kind": 3, "startTimeUnixNano": (now_ns + 7_000_000).to_string(), "endTimeUnixNano": (now_ns + 8_000_000).to_string(), "attributes": [{"key": "db.system", "value": {"stringValue": "postgresql"}}, {"key": "db.query.text", "value": {"stringValue": "SELECT * FROM items WHERE id = 2"}}]},
                    {"traceId": "ccccddddccccddddccccddddccccdddd", "spanId": "2222222222222223", "parentSpanId": "1111111111111111", "name": "SELECT", "kind": 3, "startTimeUnixNano": (now_ns + 9_000_000).to_string(), "endTimeUnixNano": (now_ns + 10_000_000).to_string(), "attributes": [{"key": "db.system", "value": {"stringValue": "postgresql"}}, {"key": "db.query.text", "value": {"stringValue": "SELECT * FROM items WHERE id = 3"}}]},
                    {"traceId": "ccccddddccccddddccccddddccccdddd", "spanId": "2222222222222224", "parentSpanId": "1111111111111111", "name": "SELECT", "kind": 3, "startTimeUnixNano": (now_ns + 11_000_000).to_string(), "endTimeUnixNano": (now_ns + 12_000_000).to_string(), "attributes": [{"key": "db.system", "value": {"stringValue": "postgresql"}}, {"key": "db.query.text", "value": {"stringValue": "SELECT * FROM items WHERE id = 4"}}]},
                    {"traceId": "ccccddddccccddddccccddddccccdddd", "spanId": "2222222222222225", "parentSpanId": "1111111111111111", "name": "SELECT", "kind": 3, "startTimeUnixNano": (now_ns + 13_000_000).to_string(), "endTimeUnixNano": (now_ns + 14_000_000).to_string(), "attributes": [{"key": "db.system", "value": {"stringValue": "postgresql"}}, {"key": "db.query.text", "value": {"stringValue": "SELECT * FROM items WHERE id = 5"}}]}
                ]
            }]
        }]
    });
    let res = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", web_proj.ingest_key))
                .body(Body::from(otlp_json.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let checkin_env = format!(
        "{{}}\n{{\"type\":\"check_in\"}}\n{}",
        json!({
            "monitor_slug": "sidekiq-nightly-reconcile",
            "status": "ok",
            "duration": 0.75,
            "environment": "production",
            "monitor_config": {"schedule": {"type": "crontab", "value": "0 3 * * *"}}
        })
    );
    let res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/{}/envelope/", web_proj.id))
                .header(
                    "x-sentry-auth",
                    format!("Sentry sentry_key={}", web_proj.ingest_key),
                )
                .body(Body::from(checkin_env))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Flush APM + wait for error indexing
    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    wait_for_indexing(&app, &keys.api_token).await;

    // Verify Releases and Monitors endpoints
    let rel_res = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/releases?project_id={}", web_proj.id))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let rel_json: Value =
        serde_json::from_slice(&to_bytes(rel_res.into_body(), 20000).await.unwrap()).unwrap();
    assert_eq!(rel_json["items"][0]["release"], "nextjs-web@3.0.0");

    let mon_res = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/monitors?project_id={}", web_proj.id))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let mon_json: Value =
        serde_json::from_slice(&to_bytes(mon_res.into_body(), 20000).await.unwrap()).unwrap();
    assert_eq!(
        mon_json["items"][0]["monitor_slug"],
        "sidekiq-nightly-reconcile"
    );

    // Verify Error Issue Lifecycle (Resolve -> Regression -> Webhook alert!)
    let issues_res = app
        .clone()
        .oneshot(
            Request::get(format!(
                "/api/v1/issues?project_id={}&category=error",
                web_proj.id
            ))
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    let issues_json: Value =
        serde_json::from_slice(&to_bytes(issues_res.into_body(), 20000).await.unwrap()).unwrap();
    let err_issue_id = issues_json["items"][0]["id"].as_str().unwrap().to_owned();

    let patch_res = app
        .clone()
        .oneshot(
            Request::patch(format!("/api/v1/issues/{err_issue_id}"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"status":"resolved"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_res.status(), StatusCode::OK);

    // Send another matching error event with a new event_id -> must regress back to unresolved!
    let repeat_env = format!(
        "{{}}\n{{\"type\":\"event\"}}\n{}",
        json!({
            "event_id": "88888888888848888888888888888882",
            "platform": "node",
            "exception": {"values": [{"type": "OtelOrdersError", "value": "pool exhausted"}]}
        })
    );
    let rep_res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/{}/envelope/", web_proj.id))
                .header(
                    "x-sentry-auth",
                    format!("Sentry sentry_key={}", web_proj.ingest_key),
                )
                .body(Body::from(repeat_env))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rep_res.status(), StatusCode::OK);
    wait_for_indexing(&app, &keys.api_token).await;

    let regressed_res = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/issues/{err_issue_id}"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let regressed_json: Value =
        serde_json::from_slice(&to_bytes(regressed_res.into_body(), 20000).await.unwrap()).unwrap();
    assert_eq!(regressed_json["status"], "unresolved");
    assert_eq!(regressed_json["regression_count"], 1);

    // Ignored status stays ignored on subsequent occurrences; invalid status returns 400.
    let ign_res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/issues/{err_issue_id}/status"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"status":"ignored"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ign_res.status(), StatusCode::OK);

    let bad_status = app
        .clone()
        .oneshot(
            Request::patch(format!("/api/v1/issues/{err_issue_id}"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"status":"bogus"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_status.status(), StatusCode::BAD_REQUEST);

    let repeat_env2 = format!(
        "{{}}\n{{\"type\":\"event\"}}\n{}",
        json!({
            "event_id": "88888888888848888888888888888883",
            "platform": "node",
            "exception": {"values": [{"type": "OtelOrdersError", "value": "pool exhausted"}]}
        })
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::post(format!("/api/{}/envelope/", web_proj.id))
                    .header(
                        "x-sentry-auth",
                        format!("Sentry sentry_key={}", web_proj.ingest_key),
                    )
                    .body(Body::from(repeat_env2))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    wait_for_indexing(&app, &keys.api_token).await;
    let still_ignored = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/issues/{err_issue_id}"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let still_ignored_json: Value =
        serde_json::from_slice(&to_bytes(still_ignored.into_body(), 20000).await.unwrap()).unwrap();
    assert_eq!(still_ignored_json["status"], "ignored");

    // Tunnel auth errors & OTLP protobuf endpoint response contract
    for (body, expected_status) in [
        ("{}\n", StatusCode::UNAUTHORIZED),
        (
            "{\"dsn\":\"http://bad@localhost/999\"}\n",
            StatusCode::NOT_FOUND,
        ),
        (
            &format!(
                "{{\"dsn\":\"http://wrongkey@localhost/{}\"}}\n",
                web_proj.id
            ),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let r = app
            .clone()
            .oneshot(
                Request::post("/api/tunnel")
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), expected_status);
    }

    // Valid protobuf OTLP ExportTraceServiceRequest (empty ExportTraceServiceRequest = 0 bytes)
    let proto_res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/{}/integration/otlp/v1/traces", web_proj.id))
                .header("content-type", "application/x-protobuf")
                .header("x-oxiscope-key", &web_proj.ingest_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(proto_res.status(), StatusCode::OK);
    assert_eq!(
        proto_res.headers()["content-type"],
        "application/x-protobuf"
    );

    let ui_res = app
        .clone()
        .oneshot(Request::get("/ui").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ui_res.status(), StatusCode::OK);
    let ui_html = String::from_utf8(
        to_bytes(ui_res.into_body(), 200_000)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(ui_html.contains("OTel + Sentry APM"));
    assert!(ui_html.contains("Embedded Fallback UI"));
    assert!(ui_html.contains("nsh-params"));

    let caps_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/capabilities")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(caps_res.status(), StatusCode::OK);
    let caps: Value =
        serde_json::from_slice(&to_bytes(caps_res.into_body(), 16384).await.unwrap()).unwrap();
    assert_eq!(caps["ui_mode"], "embedded");
    assert_eq!(caps["ui_info"]["mode"], "embedded");
    assert_eq!(caps["ui_version"], env!("CARGO_PKG_VERSION"));

    // Sentry v11 SpanStreaming v2 (`"type": "span"`) envelope via project endpoint
    let span_v2_env = format!(
        "{}\n{}\n{}",
        json!({"sdk": {"name": "sentry.javascript.node"}}),
        json!({"type": "span"}),
        json!({
            "version": 2,
            "items": [{
                "name": "GET /api/v11-probe",
                "span_id": "1234567890abcdef",
                "trace_id": "fedcba0987654321fedcba0987654321",
                "start_timestamp": 1764974880.000,
                "end_timestamp": 1764974880.040,
                "is_segment": true,
                "status": "ok",
                "attributes": {
                    "sentry.op": {"value": "http.server", "type": "string"},
                    "sentry.sdk.name": {"value": "sentry.javascript.node", "type": "string"}
                }
            }]
        })
    );
    let sv2_res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/{}/envelope/", web_proj.id))
                .header(
                    "x-sentry-auth",
                    format!("Sentry sentry_key={}", web_proj.ingest_key),
                )
                .body(Body::from(span_v2_env))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sv2_res.status(), StatusCode::OK);
    let sv2_body: Value =
        serde_json::from_slice(&to_bytes(sv2_res.into_body(), 10000).await.unwrap()).unwrap();
    assert_eq!(sv2_body["transactions_accepted"], 1);

    let received_regression = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if alerts
                .lock()
                .unwrap()
                .iter()
                .any(|a| a["event"] == "issue.regression")
            {
                break true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(received_regression);
    wh_handle.abort();
}

#[tokio::test]
async fn structured_logs_otlp_patterns_issue_context_and_diagnose() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());

    let trace_id = "abababababababababababababababab";
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let base_secs = (now_ms as f64) / 1000.0;

    // 1. Ship an error event sharing trace_id
    let ev_id = "88888888888848888888888888888881";
    let err_env = format!(
        "{{}}\n{{\"type\":\"event\"}}\n{}",
        json!({
            "event_id": ev_id,
            "level": "error",
            "contexts": {"trace": {"trace_id": trace_id}},
            "exception": {"values": [{
                "type": "ActiveRecord::ConnectionTimeoutError",
                "value": "could not obtain a connection from the pool",
                "stacktrace": {"frames": [{"filename": "app/models/order.rb", "function": "reserve!", "lineno": 42, "in_app": true}]}
            }]}
        })
    );
    let r = app
        .clone()
        .oneshot(
            Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                .body(Body::from(err_env))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    wait_for_indexing(&app, &keys.api_token).await;

    // 2. Ship Sentry Structured Logs (`"type": "log"`)
    let sentry_log_env = format!(
        "{}\n{}\n{}",
        json!({"sdk": {"name": "sentry.ruby.rails"}}),
        json!({"type": "log"}),
        json!({
            "items": [
                {
                    "timestamp": base_secs,
                    "level": "error",
                    "trace_id": trace_id,
                    "body": "Pool timeout waiting 5000ms for connection 12",
                    "attributes": {"service.name": {"value": "rails-shop", "type": "string"}}
                },
                {
                    "timestamp": base_secs + 0.05,
                    "level": "error",
                    "trace_id": trace_id,
                    "body": "Pool timeout waiting 5020ms for connection 19",
                    "attributes": {"service.name": {"value": "rails-shop", "type": "string"}}
                }
            ]
        })
    );
    let r = app
        .clone()
        .oneshot(
            Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                .body(Body::from(sentry_log_env))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let b: Value = serde_json::from_slice(&to_bytes(r.into_body(), 10000).await.unwrap()).unwrap();
    assert_eq!(b["logs_accepted"], 2);

    // 3. Ship OTLP Protobuf `/v1/logs` and OTLP JSON `/api/1/otlp/v1/logs`
    let proto_logs = oxi_ingest::otlp::encode_sample_otlp_logs_proto(
        "nextjs-web",
        &[0xab; 16],
        (now_ms as u64) * 1_000_000,
        "SSR render retry on /checkout after 120ms",
        13,
        "WARN",
    );
    let r = app
        .clone()
        .oneshot(
            Request::post("/v1/logs")
                .header("content-type", "application/x-protobuf")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::from(proto_logs))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()["content-type"], "application/x-protobuf");

    let json_logs = json!({
        "resourceLogs": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "edge"}}]},
            "scopeLogs": [{"logRecords": [{"timeUnixNano": ((now_ms as u64) * 1_000_000).to_string(), "severityNumber": 17, "body": {"stringValue": "Edge gateway 502"}, "traceId": trace_id}]}]
        }]
    });
    let r = app
        .clone()
        .oneshot(
            Request::post("/api/1/otlp/v1/logs")
                .header("content-type", "application/json")
                .header("x-oxiscope-key", &keys.ingest_key)
                .body(Body::from(json_logs.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);

    // Flush sharded log rollups + buffered logs
    let flush = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(flush.status(), StatusCode::OK);

    // 4. Synchronous CLI ingest endpoint
    let cli_res = app
        .clone()
        .oneshot(
            Request::post("/api/v1/logs/ingest")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "project_id": 1,
                        "service": "worker",
                        "trace_id": trace_id,
                        "lines": [
                            "ERROR Failed job 42 trace_id=abababababababababababababababab",
                            "{\"level\":\"info\",\"msg\":\"Worker shutdown completed\"}"
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cli_res.status(), StatusCode::OK);
    let cli_b: Value =
        serde_json::from_slice(&to_bytes(cli_res.into_body(), 10000).await.unwrap()).unwrap();
    assert_eq!(cli_b["accepted"], 2);

    // 5. Query /api/v1/logs, /patterns, /stats, /issues/{id}/context, and /diagnose
    let logs_r = app
        .clone()
        .oneshot(
            Request::get(format!(
                "/api/v1/logs?project_id=1&trace_id={trace_id}&level=warn%2B"
            ))
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logs_r.status(), StatusCode::OK);
    let logs_v: Value =
        serde_json::from_slice(&to_bytes(logs_r.into_body(), 65536).await.unwrap()).unwrap();
    assert!(logs_v["items"].as_array().unwrap().len() >= 4);

    let pat_r = app
        .clone()
        .oneshot(
            Request::get("/api/v1/logs/patterns?project_id=1&level=error%2B")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pat_r.status(), StatusCode::OK);
    let pat_v: Value =
        serde_json::from_slice(&to_bytes(pat_r.into_body(), 65536).await.unwrap()).unwrap();
    assert!(
        pat_v["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["count"] == 2)
    );

    let st_r = app
        .clone()
        .oneshot(
            Request::get("/api/v1/logs/stats?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(st_r.status(), StatusCode::OK);
    let st_v: Value =
        serde_json::from_slice(&to_bytes(st_r.into_body(), 65536).await.unwrap()).unwrap();
    assert!(st_v["error_logs"].as_u64().unwrap() >= 4);

    let iss_r = app
        .clone()
        .oneshot(
            Request::get("/api/v1/issues?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let iss_v: Value =
        serde_json::from_slice(&to_bytes(iss_r.into_body(), 65536).await.unwrap()).unwrap();
    let issue_id = iss_v["items"][0]["id"].as_str().unwrap();

    let ctx_r = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/issues/{issue_id}/context"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ctx_r.status(), StatusCode::OK);
    let ctx_v: Value =
        serde_json::from_slice(&to_bytes(ctx_r.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(ctx_v["in_app_frames"][0]["filename"], "app/models/order.rb");
    assert!(ctx_v["correlated_logs"].as_array().unwrap().len() >= 4);

    let diag_r = app
        .clone()
        .oneshot(
            Request::get("/api/v1/diagnose?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(diag_r.status(), StatusCode::OK);
    let diag_v: Value =
        serde_json::from_slice(&to_bytes(diag_r.into_body(), 65536).await.unwrap()).unwrap();
    assert_ne!(diag_v["health_status"], "healthy");
    assert!(!diag_v["findings"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn profiles_and_sql_call_stacks_reconcile_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());

    let tx_id = "11112222333344445555666677778888";
    let trace_id = "abcdef0123456789abcdef0123456789";
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let mut spans = Vec::new();
    for i in 0..6 {
        let st = now_s - 0.050 + (i as f64) * 0.004;
        spans.push(json!({
            "span_id": format!("aaaa00000000000{i}"),
            "parent_span_id": "bbbb000000000001",
            "op": "db.sql.active_record",
            "description": format!("SELECT \"products\".* FROM \"products\" WHERE \"id\" = {}", i + 1),
            "start_timestamp": st,
            "timestamp": st + 0.002,
            "data": {
                "code.stacktrace": "app/services/catalog_pricing_service.rb:12 in line_item_payload\napp/presenters/order_summary_presenter.rb:14 in present\napp.rb:166 in show"
            }
        }));
    }
    let tx_json = json!({
        "event_id": tx_id,
        "type": "transaction",
        "platform": "ruby",
        "transaction": "OrdersController#show",
        "environment": "production",
        "start_timestamp": now_s - 0.060,
        "timestamp": now_s,
        "contexts": {"trace": {"trace_id": trace_id, "span_id": "bbbb000000000001", "op": "http.server"}},
        "spans": spans,
    })
    .to_string();
    let prof_json = json!({
        "event_id": "99992222333344445555666677778888",
        "platform": "ruby",
        "environment": "production",
        "transaction": {"id": tx_id, "name": "OrdersController#show", "trace_id": trace_id, "active_thread_id": "0"},
        "profile": {
            "frames": [
                {"function": "compute_digest", "module": "TaxSignatureCalculator", "filename": "app/services/tax_signature_calculator.rb", "lineno": 15, "in_app": true},
                {"function": "show", "module": "OrdersController", "filename": "app.rb", "lineno": 166, "in_app": true}
            ],
            "stacks": [[0, 1]],
            "samples": [
                {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "10000000"},
                {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "20000000"},
                {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "30000000"}
            ]
        }
    })
    .to_string();
    let env_body = format!(
        "{{\"dsn\":\"http://{}@localhost/1\"}}\n{{\"type\":\"transaction\",\"length\":{}}}\n{}\n{{\"type\":\"profile\",\"length\":{}}}\n{}\n",
        keys.ingest_key,
        tx_json.len(),
        tx_json,
        prof_json.len(),
        prof_json
    );
    let res = app
        .clone()
        .oneshot(
            Request::post("/api/1/envelope/")
                .header("content-type", "application/x-sentry-envelope")
                .body(Body::from(env_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let ack: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 65536).await.unwrap()).unwrap();
    assert_eq!(ack["transactions_accepted"], 1);
    assert_eq!(ack["profiles_accepted"], 1);

    let flush_r = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(flush_r.status(), StatusCode::OK);

    let since = ((now_s - 300.0) * 1000.0) as i64;
    let until = ((now_s + 300.0) * 1000.0) as i64;
    let det_r = app
        .clone()
        .oneshot(
            Request::get(format!(
                "/api/v1/apm/endpoints/detail?project_id=1&transaction=OrdersController%23show&since_ms={since}&until_ms={until}"
            ))
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(det_r.status(), StatusCode::OK);
    let det: Value =
        serde_json::from_slice(&to_bytes(det_r.into_body(), 131072).await.unwrap()).unwrap();
    assert_eq!(
        det["sql_queries"][0]["call_stack"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(det["profile_count"], 1);
    assert_eq!(
        det["top_functions"][0]["function"],
        "TaxSignatureCalculator#compute_digest"
    );
    assert_eq!(det["traces"][0]["has_profile"], true);

    let tr_r = app
        .clone()
        .oneshot(
            Request::get(format!("/api/v1/apm/traces/{tx_id}"))
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tr_r.status(), StatusCode::OK);
    let tr: Value =
        serde_json::from_slice(&to_bytes(tr_r.into_body(), 131072).await.unwrap()).unwrap();
    assert_eq!(tr["event_sequence"][0]["count"], 6);
    assert_eq!(tr["event_sequence"][0]["is_n_plus_one"], true);
    assert_eq!(tr["profile"]["sample_count"], 3);
}

#[tokio::test]
async fn ui_dir_serves_nsh_bundle_rejects_traversal_and_enables_api_cors() {
    let db_dir = tempfile::tempdir().unwrap();
    let ui_dir = tempfile::tempdir().unwrap();
    std::fs::write(ui_dir.path().join("index.html"), "<html>NSH Studio</html>").unwrap();
    std::fs::write(ui_dir.path().join("version.json"), r#"{"version":"0.4.1"}"#).unwrap();
    std::fs::write(ui_dir.path().join("nsh.abc.wasm"), b"\0asm\x01\0\0\0").unwrap();
    std::fs::write(ui_dir.path().join("nsh.abc.wasm.br"), b"brwasm").unwrap();

    let store = Store::open(db_dir.path()).unwrap();
    let apm_cfg = oxi_server::ApmConfig {
        ui_dir: Some(ui_dir.path().to_path_buf()),
        ..Default::default()
    };
    let app = oxi_server::router(
        oxi_server::App::with_configs(store, oxi_server::IngestConfig::default(), apm_cfg).unwrap(),
    );

    let caps = app
        .clone()
        .oneshot(
            Request::get("/api/v1/capabilities")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(caps.status(), StatusCode::OK);
    let caps_json: Value =
        serde_json::from_slice(&to_bytes(caps.into_body(), 16384).await.unwrap()).unwrap();
    assert_eq!(caps_json["ui_mode"], "bundle");
    assert_eq!(caps_json["ui_version"], "0.4.1");
    assert_eq!(caps_json["ui_info"]["mode"], "bundle");
    assert_eq!(caps_json["ui_info"]["version"], "0.4.1");

    let idx = app
        .clone()
        .oneshot(Request::get("/ui/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(idx.status(), StatusCode::OK);
    let idx_body =
        String::from_utf8(to_bytes(idx.into_body(), 1024).await.unwrap().to_vec()).unwrap();
    assert!(idx_body.contains("NSH Studio"));

    let wasm = app
        .clone()
        .oneshot(
            Request::get("/ui/nsh.abc.wasm")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wasm.status(), StatusCode::OK);
    assert_eq!(wasm.headers()["content-type"], "application/wasm");
    assert!(wasm.headers().get("content-encoding").is_none());

    let wasm_br = app
        .clone()
        .oneshot(
            Request::get("/ui/nsh.abc.wasm")
                .header("accept-encoding", "gzip, br")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wasm_br.status(), StatusCode::OK);
    assert_eq!(wasm_br.headers()["content-type"], "application/wasm");
    assert_eq!(wasm_br.headers()["content-encoding"], "br");
    let wasm_br_body = to_bytes(wasm_br.into_body(), 1024).await.unwrap();
    assert_eq!(&wasm_br_body[..], b"brwasm");

    let trav = app
        .clone()
        .oneshot(
            Request::get("/ui/..%2Foxiscope.sqlite")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trav.status(), StatusCode::BAD_REQUEST);

    let cors = app
        .clone()
        .oneshot(
            Request::builder()
                .method("OPTIONS")
                .uri("/api/v1/projects")
                .header("origin", "http://127.0.0.1:4173")
                .header("access-control-request-method", "GET")
                .header("access-control-request-headers", "authorization")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cors.status(), StatusCode::OK);
    assert_eq!(cors.headers()["access-control-allow-origin"], "*");
}

#[derive(Clone, Default)]
struct TestMcpClient;

impl rmcp::ClientHandler for TestMcpClient {
    fn get_info(&self) -> rmcp::model::ClientConfig {
        rmcp::model::ClientConfig::default()
    }
}

#[tokio::test]
async fn mcp_streamable_http_enforces_bearer_auth_and_serves_tools_resources_prompts() {
    use rmcp::ServiceExt;
    use rmcp::transport::streamable_http_client::{
        StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
    };

    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    store
        .ingest(vec![json!({"message":"mcp http error"})])
        .unwrap();
    let issue_id = store.issues(1, 0).unwrap()["items"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let prof_payload = json!({
        "profile_id": "99999999999949998999999999999999",
        "transaction_id": "11111111111141118111111111111111",
        "trace_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "transaction": "OrdersController#show",
        "platform": "ruby",
        "sample_count": 4,
        "duration_ms": 40.0,
        "in_app_sample_pct": 100.0,
        "top_function": "TaxSignatureCalculator#compute_digest",
        "top_functions": [{
            "function": "TaxSignatureCalculator#compute_digest",
            "filename": "app/services/tax_signature_calculator.rb",
            "lineno": 8,
            "in_app": true,
            "self_samples": 4,
            "total_samples": 4,
            "self_pct": 100.0,
            "total_pct": 100.0,
            "self_ms": 40.0,
            "total_ms": 40.0
        }],
        "frames": [],
        "stacks": [],
        "samples": []
    })
    .to_string();
    let raw_tx = json!({
        "event_id": "11111111111141118111111111111111",
        "transaction": "OrdersController#show",
        "spans": []
    })
    .to_string();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    store
        .flush_apm_batch(&oxi_catalog::apm::ApmFlushBatch {
            traces: vec![oxi_catalog::apm::ApmTraceRecord {
                event_id: "11111111111141118111111111111111".into(),
                project_id: 1,
                trace_id: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
                transaction_name: "OrdersController#show".into(),
                handler_name: None,
                route_name: None,
                segment: "html".into(),
                environment: "production".into(),
                release_name: None,
                platform: "ruby".into(),
                op: "http.server".into(),
                status: "ok".into(),
                timestamp_ms: now_ms,
                duration_us: 40_000,
                db_us: 0,
                view_us: 0,
                cache_us: 0,
                http_us: 0,
                app_us: 40_000,
                span_count: 1,
                allocations: 0,
                allocations_approximate: false,
                gc_us: 0,
                has_n_plus_one: false,
                sample_reason: "profiled".into(),
                sample_weight: 1.0,
                payload_zstd: zstd::bulk::compress(raw_tx.as_bytes(), 1).unwrap(),
            }],
            profiles: vec![oxi_catalog::apm::ApmProfileRecord {
                profile_id: "99999999999949998999999999999999".into(),
                project_id: 1,
                transaction_id: Some("11111111111141118111111111111111".into()),
                trace_id: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
                transaction_name: "OrdersController#show".into(),
                environment: "production".into(),
                release_name: None,
                platform: "ruby".into(),
                timestamp_ms: now_ms,
                duration_us: 40_000,
                sample_count: 4,
                top_function: Some("TaxSignatureCalculator#compute_digest".into()),
                payload_zstd: zstd::bulk::compress(prof_payload.as_bytes(), 1).unwrap(),
            }],
            ..Default::default()
        })
        .unwrap();

    let apm_cfg = oxi_server::ApmConfig {
        mcp_allow_writes: true,
        ..Default::default()
    };
    let app = oxi_server::router(
        oxi_server::App::with_configs(store, oxi_server::IngestConfig::default(), apm_cfg).unwrap(),
    );

    // Unauthenticated POST /mcp must return 401 with WWW-Authenticate: Bearer.
    let unauth = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(unauth.headers()["www-authenticate"], "Bearer");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(format!("http://{addr}/mcp"))
            .auth_header(keys.api_token),
    );
    let client = TestMcpClient.serve(transport).await.unwrap();

    let tools = client.list_all_tools().await.unwrap();
    assert_eq!(tools.len(), 19);

    let node_res = client
        .call_tool(
            rmcp::model::CallToolRequestParams::new("get_trace_node_detail").with_arguments(
                json!({"transaction": "OrdersController#show", "node_id": 0})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    assert_ne!(node_res.is_error, Some(true));
    assert!(
        node_res.content[0]
            .as_text()
            .unwrap()
            .text
            .contains("OrdersController#show")
    );

    let prof = client
        .call_tool(
            rmcp::model::CallToolRequestParams::new("get_trace_profile").with_arguments(
                json!({"trace_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    assert!(
        prof.content[0]
            .as_text()
            .unwrap()
            .text
            .contains("TaxSignatureCalculator#compute_digest")
    );

    let upd = client
        .call_tool(
            rmcp::model::CallToolRequestParams::new("update_issue_status").with_arguments(
                json!({"issue_id": issue_id, "status": "resolved"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    assert_ne!(upd.is_error, Some(true));

    let res_list = client.list_all_resources().await.unwrap();
    assert_eq!(res_list.len(), 2);
    let status_res = client
        .read_resource(rmcp::model::ReadResourceRequestParams::new(
            "oxiscope://status",
        ))
        .await
        .unwrap();
    assert_eq!(status_res.contents.len(), 1);

    let prompt = client
        .get_prompt(rmcp::model::GetPromptRequestParams::new("triage-project"))
        .await
        .unwrap();
    assert!(!prompt.messages.is_empty());

    client.cancel().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn deploys_trends_and_high_allocation_anomaly_detection() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(oxi_server::App::new(store).unwrap());

    // Reject unauthenticated POST /api/v1/deploys
    let unauth = app
        .clone()
        .oneshot(
            Request::post("/api/v1/deploys")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"release":"app@1.0"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Record deploy using project ingest key (`x-oxiscope-key`)
    let dep = app
        .clone()
        .oneshot(
            Request::post("/api/v1/deploys")
                .header("content-type", "application/json")
                .header("x-oxiscope-key", &keys.ingest_key)
                .body(Body::from(
                    r#"{"release":"app@1.2.0","environment":"production","git_sha":"abcdef1234","description":"P1 deploy"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dep.status(), StatusCode::CREATED);

    // Send high-allocation OTLP trace (`oxiscope.allocations = 14000`, `service.version = app@1.2.0`)
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let otlp = json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": "web"}},
                    {"key": "service.version", "value": {"stringValue": "app@1.2.0"}},
                    {"key": "deployment.environment.name", "value": {"stringValue": "production"}}
                ]
            },
            "scopeSpans": [{
                "spans": [{
                    "traceId": "1234567890abcdef1234567890abcdef",
                    "spanId": "1111222233334444",
                    "name": "GET /reports/heavy",
                    "kind": "SPAN_KIND_SERVER",
                    "startTimeUnixNano": (now_ns - 50_000_000).to_string(),
                    "endTimeUnixNano": now_ns.to_string(),
                    "attributes": [
                        {"key": "http.request.method", "value": {"stringValue": "GET"}},
                        {"key": "http.route", "value": {"stringValue": "/reports/heavy"}},
                        {"key": "oxiscope.allocations", "value": {"intValue": "14000"}}
                    ]
                }]
            }]
        }]
    });
    let otlp_res = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::from(otlp.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(otlp_res.status(), StatusCode::OK);

    let flush_res = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(flush_res.status(), StatusCode::OK);

    let deploys_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/deploys?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(deploys_res.status(), StatusCode::OK);
    let deploys_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(deploys_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(deploys_json["items"][0]["release"], "app@1.2.0");
    assert_eq!(deploys_json["items"][0]["tx_count"], 1);

    let trends_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/trends?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trends_res.status(), StatusCode::OK);
    let trends_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(trends_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(trends_json["summary"]["avg_allocations"], 14_000);
    assert!(
        !trends_json["series"].as_array().unwrap().is_empty(),
        "expected populated trend series"
    );

    let perf_res = app
        .oneshot(
            Request::get("/api/v1/issues?project_id=1&category=performance")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let perf_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(perf_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(perf_json["items"].as_array().unwrap().iter().any(|i| {
        i["title"]
            .as_str()
            .unwrap_or("")
            .contains("High Memory Allocations")
    }));
}

#[tokio::test]
async fn signed_webhook_matches_error_ingress_hmac_contract_and_custom_allocation_thresholds() {
    use axum::body::Bytes;
    use std::sync::{Arc, Mutex};

    type CapturedWebhook = (Vec<(String, String)>, String);
    let received: Arc<Mutex<Vec<CapturedWebhook>>> = Arc::new(Mutex::new(Vec::new()));
    let rx_store = received.clone();
    let hook_router = axum::Router::new().route(
        "/webhooks/sentry",
        axum::routing::post(move |headers: axum::http::HeaderMap, body: Bytes| {
            let rx_store = rx_store.clone();
            async move {
                let hdrs = headers
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.as_str().to_ascii_lowercase(),
                            v.to_str().unwrap_or("").to_owned(),
                        )
                    })
                    .collect::<Vec<_>>();
                let raw = String::from_utf8_lossy(&body).into_owned();
                rx_store.lock().unwrap().push((hdrs, raw));
                StatusCode::ACCEPTED
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_addr = listener.local_addr().unwrap();
    let hook_task = tokio::spawn(async move {
        let _ = axum::serve(listener, hook_router).await;
    });

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let secret = "test-sentry-client-secret";
    let app = oxi_server::router(
        oxi_server::App::with_configs(
            store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                alert_webhook_url: Some(format!("http://{hook_addr}/webhooks/sentry")),
                alert_webhook_secret: Some(secret.to_owned()),
                alert_base_url: Some("https://oxi.example.com".to_owned()),
                high_allocations_warn: 100_000,
                high_allocations_critical: 250_000,
                ..Default::default()
            },
        )
        .unwrap(),
    );

    let queue_stats = queue_status(&app, &keys.api_token).await;
    assert_eq!(queue_stats["high_allocations_warn"], 100_000);
    assert_eq!(queue_stats["high_allocations_critical"], 250_000);

    let err_env = format!(
        "{{}}\n{{\"type\":\"event\"}}\n{}",
        json!({
            "event_id": "aaaaaaaabbbb4ccc8ddd111111111111",
            "platform": "ruby",
            "culprit": "CheckoutsController#create",
            "exception": {"values": [{"type": "PayuniTimeout", "value": "gateway 504"}]}
        })
    );
    let err_res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                .body(Body::from(err_env))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_res.status(), StatusCode::OK);

    let now_epoch_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    };
    let t1 = now_epoch_ms();
    let tx_ok = format!(
        "{{}}\n{{\"type\":\"transaction\"}}\n{}",
        json!({
            "event_id": "11111111222243338444555555555555",
            "transaction": "GraphQL/query.CourseList",
            "start_timestamp": (t1 - 40) as f64 / 1000.0,
            "timestamp": t1 as f64 / 1000.0,
            "measurements": {"oxiscope.allocations": {"value": 50_000, "unit": "none"}},
            "contexts": {"trace": {"trace_id": "11111111222233334444555555555555", "span_id": "1111111122223333", "op": "http.server"}}
        })
    );
    let tx_heavy = format!(
        "{{}}\n{{\"type\":\"transaction\"}}\n{}",
        json!({
            "event_id": "22222222333344448555666666666666",
            "transaction": "ExportsController#csv",
            "start_timestamp": (t1 - 120) as f64 / 1000.0,
            "timestamp": t1 as f64 / 1000.0,
            "measurements": {"oxiscope.allocations": {"value": 150_000, "unit": "none"}},
            "contexts": {"trace": {"trace_id": "22222222333344445555666666666666", "span_id": "2222222233334444", "op": "http.server"}}
        })
    );
    for body in [tx_ok, tx_heavy] {
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    let flush_res = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(flush_res.status(), StatusCode::OK);

    for _ in 0..40 {
        if queue_status(&app, &keys.api_token).await["pending_events"] == 0
            && !received.lock().unwrap().is_empty()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    let ep_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/endpoints?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ep_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ep_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    let items = ep_json["items"].as_array().unwrap();
    let course_ep = items
        .iter()
        .find(|e| e["transaction"] == "GraphQL/query.CourseList")
        .unwrap();
    let heavy_ep = items
        .iter()
        .find(|e| e["transaction"] == "ExportsController#csv")
        .unwrap();
    assert_eq!(course_ep["high_allocations"], false);
    assert_eq!(heavy_ep["high_allocations"], true);

    let perf_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/issues?project_id=1&category=performance")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let perf_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(perf_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    let perf_titles: Vec<&str> = perf_json["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["title"].as_str())
        .collect();
    assert!(
        perf_titles
            .iter()
            .any(|t| t.contains("ExportsController#csv"))
    );
    assert!(
        !perf_titles
            .iter()
            .any(|t| t.contains("GraphQL/query.CourseList"))
    );

    let captured = received.lock().unwrap();
    assert!(!captured.is_empty(), "expected signed webhook delivery");
    let (hdrs, raw_body) = &captured[0];
    let find_hdr = |name: &str| {
        hdrs.iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    };
    let sig = find_hdr("sentry-hook-signature").expect("missing sentry-hook-signature");
    let expected_sig = oxi_server::hmac_sha256_hex(secret.as_bytes(), raw_body.as_bytes());
    assert_eq!(sig, expected_sig);
    assert_eq!(
        find_hdr("x-oxiscope-signature"),
        Some(expected_sig.as_str())
    );
    let ts: i64 = find_hdr("sentry-hook-timestamp")
        .expect("missing sentry-hook-timestamp")
        .parse()
        .unwrap();
    assert!((now_epoch_ms() / 1000 - ts).abs() <= 60);

    let parsed: Value = serde_json::from_str(raw_body).unwrap();
    assert!(
        parsed["data"]["issue"]["id"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert!(
        parsed["data"]["issue"]["web_url"]
            .as_str()
            .is_some_and(|u| u.starts_with("https://oxi.example.com/ui/#issue="))
    );

    hook_task.abort();
}

#[tokio::test]
async fn capabilities_report_retention_and_otlp_non_sql_skips_n_plus_one() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_configs(
            store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                trace_retention_days: 14,
                rollup_retention_days: 180,
                ..Default::default()
            },
        )
        .unwrap(),
    );

    let caps_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/capabilities")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(caps_res.status(), StatusCode::OK);
    let caps: Value = serde_json::from_slice(
        &axum::body::to_bytes(caps_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(caps["trace_retention_days"], 14);
    assert_eq!(caps["rollup_retention_days"], 180);
    assert_eq!(caps["retention"]["trace_retention_days"], 14);
    assert_eq!(caps["retention"]["rollup_retention_days"], 180);
    assert_eq!(caps["retention"]["errors_pruned"], false);

    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut spans = vec![serde_json::json!({
        "traceId": "aaabbbcccdddeeefff00011122233344",
        "spanId": "1000000000000001",
        "name": "GET /api/cache-heavy",
        "kind": 2,
        "startTimeUnixNano": now_ns.to_string(),
        "endTimeUnixNano": (now_ns + 50_000_000).to_string(),
        "attributes": [
            {"key": "http.request.method", "value": {"stringValue": "GET"}},
            {"key": "http.route", "value": {"stringValue": "/api/cache-heavy"}}
        ]
    })];
    for idx in 0..8 {
        spans.push(serde_json::json!({
            "traceId": "aaabbbcccdddeeefff00011122233344",
            "spanId": format!("20000000000000{:02}", idx + 1),
            "parentSpanId": "1000000000000001",
            "name": "GET",
            "kind": 3,
            "startTimeUnixNano": (now_ns + (idx as u64 + 1) * 1_000_000).to_string(),
            "endTimeUnixNano": (now_ns + (idx as u64 + 1) * 1_000_000 + 800_000).to_string(),
            "attributes": [
                {"key": "db.system", "value": {"stringValue": "redis"}},
                {"key": "db.statement", "value": {"stringValue": "GET key:123"}}
            ]
        }));
    }
    let otlp_body = serde_json::json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "api"}}]},
            "scopeSpans": [{"spans": spans}]
        }]
    });
    let ingest_res = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::from(otlp_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ingest_res.status(), StatusCode::OK);

    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let n1_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/n-plus-one?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let n1_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(n1_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(n1_json["items"].as_array().unwrap().is_empty());

    let perf_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/issues?project_id=1&category=performance")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let perf_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(perf_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(perf_json["items"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn forwarder_retries_503_and_429_honors_retry_after_and_reports_queue_counters() {
    use axum::response::IntoResponse;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_cl = attempts.clone();
    let accepted_bodies = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
    let accepted_cl = accepted_bodies.clone();

    let mock_router = axum::Router::new().route(
        "/api/1/envelope/",
        axum::routing::post(move |body: axum::body::Bytes| {
            let attempts = attempts_cl.clone();
            let accepted = accepted_cl.clone();
            async move {
                let text = String::from_utf8_lossy(&body).to_string();
                if text.contains("permanent-reject") {
                    return (StatusCode::BAD_REQUEST, "bad event").into_response();
                }
                let n = attempts.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response()
                } else if n == 1 {
                    let mut resp = (StatusCode::TOO_MANY_REQUESTS, "slow down").into_response();
                    resp.headers_mut()
                        .insert(axum::http::header::RETRY_AFTER, "1".parse().unwrap());
                    resp
                } else {
                    accepted.lock().await.push(text);
                    (StatusCode::OK, "{}").into_response()
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream_handle = tokio::spawn(async move {
        axum::serve(listener, mock_router).await.unwrap();
    });

    let primary_dir = tempfile::tempdir().unwrap();
    let primary_store = Store::open(primary_dir.path()).unwrap();
    let primary_keys = primary_store.credentials().unwrap();
    let upstream_dsn = format!("http://upstreamkey@127.0.0.1:{}/1", addr.port());
    let primary_app = oxi_server::router(
        oxi_server::App::with_configs(
            primary_store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                forward_errors_dsn: Some(upstream_dsn),
                ..Default::default()
            },
        )
        .unwrap(),
    );

    for (ev_id, msg) in [
        ("77777777777747778777777777777771", "retryable error"),
        ("77777777777747778777777777777772", "permanent-reject"),
    ] {
        let res = primary_app
            .clone()
            .oneshot(
                Request::post(format!(
                    "/api/1/envelope/?sentry_key={}",
                    primary_keys.ingest_key
                ))
                .body(Body::from(format!(
                    "{{}}\n{{\"type\":\"event\"}}\n{}",
                    json!({"event_id": ev_id, "message": msg})
                )))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    let final_q = tokio::time::timeout(std::time::Duration::from_secs(6), async {
        loop {
            let r = primary_app
                .clone()
                .oneshot(
                    Request::get("/api/v1/queue")
                        .header(
                            "authorization",
                            format!("Bearer {}", primary_keys.api_token),
                        )
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let q: Value = serde_json::from_slice(
                &axum::body::to_bytes(r.into_body(), 1_048_576)
                    .await
                    .unwrap(),
            )
            .unwrap();
            let fwd = &q["error_forwarder"];
            if fwd["forwarded"].as_u64().unwrap_or(0) >= 1
                && fwd["dropped"].as_u64().unwrap_or(0) >= 1
                && fwd["pending"].as_u64().unwrap_or(1) == 0
            {
                break q;
            }
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        }
    })
    .await
    .expect("error forwarder must finish retries and update queue counters");

    let fwd = &final_q["error_forwarder"];
    assert_eq!(fwd["enabled"], true);
    assert!(fwd["forwarded"].as_u64().unwrap() >= 1);
    assert!(fwd["retried"].as_u64().unwrap() >= 2);
    assert!(fwd["failed"].as_u64().unwrap() >= 1);
    assert!(fwd["dropped"].as_u64().unwrap() >= 1);
    assert_eq!(fwd["pending"], 0);
    assert!(attempts.load(Ordering::SeqCst) >= 3);
    let sent_text = accepted_bodies.lock().await.join("\n");
    assert!(sent_text.contains("retryable error"));
    upstream_handle.abort();
}

#[tokio::test]
async fn otlp_trace_assembler_joins_split_batches_and_flushes_idle_orphans() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_configs(
            store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                otlp_trace_idle: std::time::Duration::from_millis(80),
                ..Default::default()
            },
        )
        .unwrap(),
    );

    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;

    // Batch 1: 6 child SQL spans arrive before the enclosing SERVER root finishes.
    let mut child_spans = Vec::new();
    for idx in 0..6 {
        child_spans.push(json!({
            "traceId": "deadbeefdeadbeefdeadbeefdeadbeef",
            "spanId": format!("22220000000000{:02}", idx + 1),
            "parentSpanId": "1111000000000001",
            "name": "SELECT",
            "kind": 3,
            "startTimeUnixNano": (now_ns + (idx as u64 + 1) * 1_000_000).to_string(),
            "endTimeUnixNano": (now_ns + (idx as u64 + 1) * 1_000_000 + 700_000).to_string(),
            "attributes": [
                {"key": "db.system.name", "value": {"stringValue": "postgresql"}},
                {"key": "db.query.text", "value": {"stringValue": "SELECT * FROM items WHERE id = 42"}}
            ]
        }));
    }
    let batch1 = json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "shop-api"}}]},
            "scopeSpans": [{"spans": child_spans}]
        }]
    });
    let r1 = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::from(batch1.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    // Flush immediately: incomplete trace should still be held waiting for SERVER root.
    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ep_before = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/endpoints?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ep_before_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ep_before.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(ep_before_json["items"].as_array().unwrap().is_empty());

    // Batch 2: SERVER root span arrives -> assembles both batches immediately into 1 transaction.
    let batch2 = json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "shop-api"}}]},
            "scopeSpans": [{"spans": [{
                "traceId": "deadbeefdeadbeefdeadbeefdeadbeef",
                "spanId": "1111000000000001",
                "parentSpanId": "0000999988887777",
                "name": "GET /orders",
                "kind": 2,
                "startTimeUnixNano": now_ns.to_string(),
                "endTimeUnixNano": (now_ns + 20_000_000).to_string(),
                "attributes": [
                    {"key": "http.request.method", "value": {"stringValue": "GET"}},
                    {"key": "http.route", "value": {"stringValue": "/orders"}}
                ]
            }]}]
        }]
    });
    let r2 = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::from(batch2.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);

    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let ep_after = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/endpoints?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ep_after_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ep_after.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    let items = ep_after_json["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["transaction"], "GET /orders");
    assert_eq!(items[0]["count"], 1);
    assert_eq!(items[0]["n_plus_one_count"], 1);

    let trace_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/traces/deadbeefdeadbeefdeadbeefdeadbeef")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let trace_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(trace_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(trace_json["span_count"], 7);

    // Orphan child span without a root eventually flushes on idle timeout (80ms).
    let orphan = json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "worker"}}]},
            "scopeSpans": [{"spans": [{
                "traceId": "cafecafecafecafecafecafecafecafe",
                "spanId": "3333000000000001",
                "parentSpanId": "9999000000000001",
                "name": "POST https://hooks.test/ping",
                "kind": 3,
                "startTimeUnixNano": now_ns.to_string(),
                "endTimeUnixNano": (now_ns + 5_000_000).to_string()
            }]}]
        }]
    });
    let r_orphan = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::from(orphan.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_orphan.status(), StatusCode::OK);

    tokio::time::sleep(std::time::Duration::from_millis(160)).await;
    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let ep_orphan = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/endpoints?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ep_orphan_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ep_orphan.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(
        ep_orphan_json["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["transaction"] == "POST https://hooks.test/ping")
    );
}

#[tokio::test]
async fn approximate_allocations_suppress_findings_and_gc_time_appears_in_breakdown() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let keys = store.credentials().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_configs(
            store,
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                high_allocations_warn: 50_000,
                high_allocations_critical: 100_000,
                ..Default::default()
            },
        )
        .unwrap(),
    );

    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let tx_payload = json!({
        "event_id": "88888888888848888888888888888881",
        "type": "transaction",
        "platform": "ruby",
        "environment": "production",
        "transaction": "FallbackController#index",
        "start_timestamp": now_s - 0.05,
        "timestamp": now_s,
        "tags": {
            "oxiscope.allocations_approximate": "true"
        },
        "measurements": {
            "oxiscope.allocations": {"value": 200_000, "unit": "none"},
            "oxiscope.gc_time_ms": {"value": 12.0, "unit": "millisecond"}
        },
        "contexts": {
            "trace": {
                "trace_id": "abcd1234abcd1234abcd1234abcd1234",
                "span_id": "1234abcd1234abcd",
                "op": "http.server",
                "status": "ok"
            }
        },
        "spans": []
    });
    let env_body = format!("{{\"type\":\"transaction\"}}\n{}\n", tx_payload);
    let post_res = app
        .clone()
        .oneshot(
            Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                .body(Body::from(format!("{{}}\n{env_body}")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_res.status(), StatusCode::OK);

    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let ep_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/endpoints?project_id=1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ep_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ep_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    let item = &ep_json["items"][0];
    assert_eq!(item["transaction"], "FallbackController#index");
    assert_eq!(item["avg_allocations"], 200_000);
    assert_eq!(item["allocations_approximate"], true);
    assert_eq!(item["high_allocations"], false);
    assert_eq!(item["avg_gc_ms"], 12.0);
    assert_eq!(item["breakdown_ms"]["gc"], 12.0);

    let issues_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/issues?project_id=1&category=performance")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let issues_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(issues_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(issues_json["items"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn sample_rate_weighted_rollups_rank_true_traffic_across_sentry_and_otlp() {
    let dir = tempfile::tempdir().unwrap();
    let app = oxi_server::router(oxi_server::App::new(Store::open(dir.path()).unwrap()).unwrap());
    let keys = Store::open(dir.path()).unwrap().credentials().unwrap();
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();

    let send_sentry = |tx_name: &str, rate: &str, dur_s: f64, idx: usize| {
        let env_hdr = json!({ "trace": { "sample_rate": rate } });
        let body = json!({
            "event_id": format!("12121212121241218121{:012x}", idx),
            "type": "transaction",
            "platform": "ruby",
            "transaction": tx_name,
            "start_timestamp": now_s - dur_s,
            "timestamp": now_s,
            "contexts": { "trace": { "op": "http.server", "status": "ok" } },
            "spans": []
        });
        format!("{env_hdr}\n{{\"type\":\"transaction\"}}\n{body}\n")
    };

    for i in 0..10 {
        let body = send_sentry("HighVolController#index", "0.005", 0.020, i);
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
    // 2 slow outliers sampled at a higher rate (0.5 -> weight 2) on HighVolController#index
    for i in 10..12 {
        let body = send_sentry("HighVolController#index", "0.5", 0.150, i);
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
    for i in 20..40 {
        let body = send_sentry("LowVolController#show", "0.5", 0.030, i);
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    let now_ns = (now_s * 1_000_000_000.0) as u64;
    let otlp = json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "edge"}}]},
            "scopeSpans": [{
                "spans": [{
                    "traceId": "aa22bb22cc22dd22ee22ff2200112233",
                    "spanId": "1111222233334444",
                    "traceState": "ot=th:8",
                    "name": "GET /health",
                    "kind": "SPAN_KIND_SERVER",
                    "startTimeUnixNano": (now_ns - 5_000_000).to_string(),
                    "endTimeUnixNano": now_ns.to_string(),
                    "attributes": [
                        {"key": "http.request.method", "value": {"stringValue": "GET"}},
                        {"key": "http.route", "value": {"stringValue": "/health"}}
                    ]
                }]
            }]
        }]
    });
    let otlp_res = app
        .clone()
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {}", keys.ingest_key))
                .body(Body::from(otlp.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(otlp_res.status(), StatusCode::OK);

    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let ep_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/apm/endpoints?project_id=1&sort=impact")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let ep_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ep_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    let items = ep_json["items"].as_array().unwrap();
    assert_eq!(items[0]["transaction"], "HighVolController#index");
    assert_eq!(items[0]["count"], 12);
    assert_eq!(items[0]["estimated_count"], 2004);
    assert!(items[0]["p50_ms"].as_f64().unwrap() < 30.0);
    assert_eq!(items[1]["transaction"], "LowVolController#show");
    assert_eq!(items[1]["count"], 20);
    assert_eq!(items[1]["estimated_count"], 40);
    let health = items
        .iter()
        .find(|i| i["transaction"] == "GET /health")
        .unwrap();
    assert_eq!(health["count"], 1);
    assert_eq!(health["estimated_count"], 2);
    assert_eq!(health["effective_sample_rate"], 0.5);
}

#[tokio::test]
async fn unbiased_aggregate_trace_weights_tail_sampled_outliers_and_reports_population() {
    let dir = tempfile::tempdir().unwrap();
    let app = oxi_server::router(
        oxi_server::App::with_configs(
            Store::open(dir.path()).unwrap(),
            oxi_server::IngestConfig::default(),
            oxi_server::ApmConfig {
                max_exemplars_per_sec: 10_000,
                high_allocations_warn: 0,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let keys = Store::open(dir.path()).unwrap().credentials().unwrap();
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();

    for i in 0..100 {
        let tx = json!({
            "event_id": format!("20202020202040208020{:012x}", i),
            "type": "transaction",
            "platform": "ruby",
            "transaction": "MixedController#index",
            "start_timestamp": now_s - 0.020,
            "timestamp": now_s,
            "contexts": { "trace": { "span_id": "root01", "op": "http.server", "status": "ok" } },
            "spans": [
                {
                    "span_id": format!("fast-{i}"),
                    "parent_span_id": "root01",
                    "op": "view.render",
                    "description": "items/index.html.erb",
                    "start_timestamp": now_s - 0.015,
                    "timestamp": now_s - 0.005
                }
            ]
        });
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(format!(
                        "{{}}\n{{\"type\":\"transaction\"}}\n{tx}\n"
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    for i in 0..5 {
        let mut spans = Vec::new();
        for q in 0..6 {
            spans.push(json!({
                "span_id": format!("n1-{i}-{q}"),
                "parent_span_id": "root01",
                "op": "db.sql.active_record",
                "description": format!("SELECT * FROM line_items WHERE id = {}", q + 1),
                "start_timestamp": now_s - 0.300 + (q as f64) * 0.020,
                "timestamp": now_s - 0.285 + (q as f64) * 0.020
            }));
        }
        let tx = json!({
            "event_id": format!("30303030303040308030{:012x}", i),
            "type": "transaction",
            "platform": "ruby",
            "transaction": "MixedController#index",
            "start_timestamp": now_s - 0.350,
            "timestamp": now_s,
            "contexts": { "trace": { "span_id": "root01", "op": "http.server", "status": "ok" } },
            "spans": spans
        });
        let res = app
            .clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(format!(
                        "{{}}\n{{\"type\":\"transaction\"}}\n{tx}\n"
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let det_res = app
        .clone()
        .oneshot(
            Request::get(
                "/api/v1/apm/endpoints/detail?project_id=1&transaction=MixedController%23index&latency_range=full",
            )
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(det_res.status(), StatusCode::OK);
    let det: Value = serde_json::from_slice(
        &axum::body::to_bytes(det_res.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    let agg = &det["aggregate_trace"];
    assert_eq!(agg["population_count"], 105);
    assert_eq!(agg["population_estimated_count"], 105);
    assert!(agg["candidate_trace_count"].as_u64().unwrap() < 40);
    assert!(agg["sample_reasons"]["baseline"].as_u64().unwrap() > 0);
    assert!(agg["weighted_trace_count"].as_f64().unwrap() > 50.0);
    let n1_node = agg["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["is_n_plus_one"] == true);
    if let Some(n1) = n1_node {
        assert!(n1["occurrence_pct"].as_f64().unwrap() < 12.0);
    }
}

#[tokio::test]
async fn unified_endpoint_naming_converges_sentry_and_otlp_and_switches_via_patch() {
    let dir = tempfile::tempdir().unwrap();
    let app = oxi_server::router(oxi_server::App::new(Store::open(dir.path()).unwrap()).unwrap());
    let keys = Store::open(dir.path()).unwrap().credentials().unwrap();
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let now_ns = (now_s * 1_000_000_000.0) as u64;

    let send_both = |suffix: u8, trace_hex: &str, url_id: &str| {
        let tx_id = format!("414141414141414181410000000000{suffix:02x}");
        let prof_id = format!("515151515151415181510000000000{suffix:02x}");
        let sentry_tx = json!({
            "event_id": tx_id,
            "type": "transaction",
            "platform": "ruby",
            "transaction": "OrdersController#show",
            "request": { "method": "GET", "url": format!("https://shop.test/orders/{url_id}") },
            "start_timestamp": now_s - 0.03,
            "timestamp": now_s,
            "contexts": { "trace": { "trace_id": trace_hex, "op": "http.server", "status": "ok" } },
            "spans": []
        });
        let prof = json!({
            "event_id": prof_id,
            "platform": "ruby",
            "transaction": { "id": tx_id, "name": "OrdersController#show", "trace_id": trace_hex, "active_thread_id": "0" },
            "profile": {
                "frames": [{"function": "OrdersController#show", "filename": "app/controllers/orders_controller.rb", "lineno": 10, "in_app": true}],
                "stacks": [[0]],
                "samples": [{"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "5000000"}]
            }
        });
        let env_body = format!(
            "{{}}\n{{\"type\":\"transaction\"}}\n{sentry_tx}\n{{\"type\":\"profile\"}}\n{prof}\n"
        );
        let otlp = json!({
            "resourceSpans": [{
                "resource": {"attributes": [
                    {"key": "service.name", "value": {"stringValue": "rails"}},
                    {"key": "telemetry.sdk.language", "value": {"stringValue": "ruby"}}
                ]},
                "scopeSpans": [{
                    "spans": [
                        {
                            "traceId": trace_hex,
                            "spanId": format!("10000000000000{suffix:02x}"),
                            "name": "GET /orders/:id",
                            "kind": 2,
                            "startTimeUnixNano": (now_ns - 25_000_000).to_string(),
                            "endTimeUnixNano": now_ns.to_string(),
                            "attributes": [
                                {"key": "http.request.method", "value": {"stringValue": "GET"}},
                                {"key": "http.route", "value": {"stringValue": "/orders/:id"}}
                            ]
                        },
                        {
                            "traceId": trace_hex,
                            "spanId": format!("20000000000000{suffix:02x}"),
                            "parentSpanId": format!("10000000000000{suffix:02x}"),
                            "name": "OrdersController#show",
                            "kind": 1,
                            "startTimeUnixNano": (now_ns - 20_000_000).to_string(),
                            "endTimeUnixNano": (now_ns - 2_000_000).to_string(),
                            "attributes": [
                                {"key": "code.namespace", "value": {"stringValue": "OrdersController"}},
                                {"key": "code.function", "value": {"stringValue": "show"}}
                            ]
                        }
                    ]
                }]
            }]
        });
        (env_body, otlp.to_string())
    };

    let (env1, otlp1) = send_both(1, "aaaa1111aaaa1111aaaa1111aaaa1111", "42");
    assert_eq!(
        app.clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(env1))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::post("/v1/traces")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {}", keys.ingest_key))
                    .body(Body::from(otlp1))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    // Alias lookup by http_route finds OrdersController#show
    let alias_det = app
        .clone()
        .oneshot(
            Request::get(
                "/api/v1/apm/endpoints/detail?project_id=1&transaction=GET%20%2Forders%2F%3Aid",
            )
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(alias_det.status(), StatusCode::OK);
    let alias_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(alias_det.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(alias_json["transaction"], "OrdersController#show");
    assert_eq!(alias_json["handler"], "OrdersController#show");
    assert_eq!(alias_json["http_route"], "GET /orders/:id");
    assert_eq!(alias_json["count"], 2);
    assert_eq!(alias_json["profile_count"], 1);

    // Invalid endpoint_naming returns 400
    assert_eq!(
        app.clone()
            .oneshot(
                Request::patch("/api/v1/projects/1")
                    .header("authorization", format!("Bearer {}", keys.api_token))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"endpoint_naming":"bogus"}"#))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    // Switch project 1 to "route"
    let patch_res = app
        .clone()
        .oneshot(
            Request::patch("/api/v1/projects/1")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"endpoint_naming":"route"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_res.status(), StatusCode::OK);

    let (env2, otlp2) = send_both(2, "bbbb2222bbbb2222bbbb2222bbbb2222", "99");
    assert_eq!(
        app.clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(env2))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::post("/v1/traces")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {}", keys.ingest_key))
                    .body(Body::from(otlp2))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let route_det = app
        .clone()
        .oneshot(
            Request::get(
                "/api/v1/apm/endpoints/detail?project_id=1&transaction=GET%20%2Forders%2F%3Aid",
            )
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(route_det.status(), StatusCode::OK);
    let route_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(route_det.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(route_json["transaction"], "GET /orders/:id");
    assert_eq!(route_json["handler"], "OrdersController#show");
    assert_eq!(route_json["http_route"], "GET /orders/:id");
    assert_eq!(route_json["count"], 2);
    assert_eq!(route_json["profile_count"], 1);
}

#[tokio::test]
async fn rails_opt_in_view_orm_and_middleware_spans_collapse_without_polluting_sql() {
    let dir = tempfile::tempdir().unwrap();
    let app = oxi_server::router(oxi_server::App::new(Store::open(dir.path()).unwrap()).unwrap());
    let keys = Store::open(dir.path()).unwrap().credentials().unwrap();
    let base_s = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64())
        - 1.0;
    let trace_id = "c0c0c0c0c0c040c080c0000000000001";
    let root_span_id = "1000000000000001";

    let sentry_tx = json!({
        "event_id": "d0d0d0d0d0d040d080d0000000000001",
        "type": "transaction",
        "platform": "ruby",
        "transaction": "OrdersController#show",
        "start_timestamp": base_s,
        "timestamp": base_s + 0.100, // 100ms total
        "contexts": {
            "trace": {
                "trace_id": trace_id,
                "span_id": root_span_id,
                "op": "http.server",
                "status": "ok"
            }
        },
        "spans": [
            {
                "trace_id": trace_id,
                "span_id": "2000000000000001",
                "parent_span_id": root_span_id,
                "op": "middleware.rack",
                "description": "Rack::Runtime",
                "start_timestamp": base_s + 0.001,
                "timestamp": base_s + 0.099,
                "data": { "oxiscope.category": "mw" }
            },
            {
                "trace_id": trace_id,
                "span_id": "2000000000000002",
                "parent_span_id": "2000000000000001",
                "op": "middleware.rack",
                "description": "Rack::Attack",
                "start_timestamp": base_s + 0.005,
                "timestamp": base_s + 0.097,
                "data": { "oxiscope.category": "mw" }
            },
            {
                "trace_id": trace_id,
                "span_id": "3000000000000001",
                "parent_span_id": "2000000000000002",
                "op": "view.process_action.action_controller",
                "description": "OrdersController#show",
                "start_timestamp": base_s + 0.010,
                "timestamp": base_s + 0.095
            },
            {
                "trace_id": trace_id,
                "span_id": "4000000000000001",
                "parent_span_id": "3000000000000001",
                "op": "template.render_layout",
                "description": "app/views/layouts/application.html.erb",
                "start_timestamp": base_s + 0.015,
                "timestamp": base_s + 0.090,
                "data": { "oxiscope.category": "view" }
            },
            {
                "trace_id": trace_id,
                "span_id": "5000000000000001",
                "parent_span_id": "4000000000000001",
                "op": "template.render_template.action_view",
                "description": "app/views/orders/show.html.erb",
                "start_timestamp": base_s + 0.020,
                "timestamp": base_s + 0.085
            },
            {
                "trace_id": trace_id,
                "span_id": "6000000000000001",
                "parent_span_id": "5000000000000001",
                "op": "template.render_collection",
                "description": "app/views/orders/_item.html.erb",
                "start_timestamp": base_s + 0.025,
                "timestamp": base_s + 0.080,
                "data": { "oxiscope.category": "view", "count": 25, "cache_hits": 10 }
            },
            {
                "trace_id": trace_id,
                "span_id": "7000000000000001",
                "parent_span_id": "6000000000000001",
                "op": "template.render_partial",
                "description": "app/views/orders/_summary.html.erb",
                "start_timestamp": base_s + 0.030,
                "timestamp": base_s + 0.060,
                "data": { "oxiscope.category": "view" }
            },
            {
                "trace_id": trace_id,
                "span_id": "8000000000000001",
                "parent_span_id": "6000000000000001",
                "op": "db.sql.active_record",
                "description": "SELECT \"orders\".* FROM \"orders\" WHERE \"orders\".\"id\" = ?",
                "start_timestamp": base_s + 0.060,
                "timestamp": base_s + 0.070,
                "data": { "oxiscope.category": "db" }
            },
            {
                "trace_id": trace_id,
                "span_id": "9000000000000001",
                "parent_span_id": "6000000000000001",
                "op": "db.orm.instantiate",
                "description": "Order",
                "start_timestamp": base_s + 0.070,
                "timestamp": base_s + 0.078,
                "data": { "oxiscope.category": "db", "record_count": 25, "class_name": "Order" }
            }
        ]
    });
    let env_body = format!("{{}}\n{{\"type\":\"transaction\"}}\n{sentry_tx}\n");
    assert_eq!(
        app.clone()
            .oneshot(
                Request::post(format!("/api/1/envelope/?sentry_key={}", keys.ingest_key))
                    .body(Body::from(env_body))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let _ = app
        .clone()
        .oneshot(
            Request::post("/api/v1/apm/flush")
                .header("authorization", format!("Bearer {}", keys.api_token))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let det = app
        .clone()
        .oneshot(
            Request::get(
                "/api/v1/apm/endpoints/detail?project_id=1&transaction=OrdersController%23show&depth=6",
            )
            .header("authorization", format!("Bearer {}", keys.api_token))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(det.status(), StatusCode::OK);
    let det_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(det.into_body(), 1_048_576)
            .await
            .unwrap(),
    )
    .unwrap();

    // db = 10ms SQL + 8ms ORM instantiate = 18ms; view = 75ms layout - 18ms db = 57ms (no double counting).
    let db_ms = det_json["breakdown_ms"]["db"].as_f64().unwrap();
    let view_ms = det_json["breakdown_ms"]["view"].as_f64().unwrap();
    assert!((db_ms - 18.0).abs() < 0.1, "db_ms={db_ms}");
    assert!((view_ms - 57.0).abs() < 0.1, "view_ms={view_ms}");

    // sql_queries must include only executable SQL, never db.orm.instantiate.
    let sqls = det_json["sql_queries"].as_array().unwrap();
    assert_eq!(sqls.len(), 1);
    assert_eq!(
        sqls[0]["sample_sql"],
        "SELECT \"orders\".* FROM \"orders\" WHERE \"orders\".\"id\" = ?"
    );

    let tree_text = det_json["aggregate_trace"]["tree_text"].as_str().unwrap();
    assert!(
        tree_text.contains("2 middleware layers"),
        "tree_text={tree_text}"
    );

    let nodes = det_json["aggregate_trace"]["nodes"].as_array().unwrap();
    let coll_node = nodes
        .iter()
        .find(|n| n["op"] == "template.render_collection")
        .expect("missing collection node");
    let inst_node = nodes
        .iter()
        .find(|n| n["op"] == "db.orm.instantiate")
        .expect("missing instantiation node");
    assert_eq!(coll_node["category"], "view");
    assert!((coll_node["avg_duration_ms"].as_f64().unwrap() - 55.0).abs() < 0.2);
    // collection (55ms) - partial (30ms) - sql (10ms) - inst (8ms) = 7ms self time.
    assert!((coll_node["avg_self_ms"].as_f64().unwrap() - 7.0).abs() < 0.2);
    assert_eq!(inst_node["category"], "db");
    assert_eq!(inst_node["label"], "Order");
    assert_eq!(inst_node["parent_id"], coll_node["node_id"]);
}
