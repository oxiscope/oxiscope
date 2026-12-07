use oxi_catalog::{
    Store,
    apm::{ApmFlushBatch, ApmRollupDelta, ApmSqlRollupDelta, ApmTraceRecord},
    logs::{DiagnoseQuery, LogListQuery, LogPatternQuery, LogStatsQuery},
};
use oxi_ingest::apm::LatencyHistogram;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::Write,
    path::Path,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn oxi(cfg_dir: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_oxi"));
    c.env("OXISCOPE_CONFIG_DIR", cfg_dir)
        .env_remove("OXISCOPE_DATA_DIR")
        .env_remove("OXISCOPE_URL")
        .env_remove("OXISCOPE_API_TOKEN")
        .env_remove("OXISCOPE_PROFILE");
    c
}

fn seed_rich_store(dir: &Path) -> (String, String, String) {
    let mut store = Store::open(dir).unwrap();
    let keys = store.credentials().unwrap();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let minute = now_ms.div_euclid(60_000);
    let trace_id = "1234567890abcdef1234567890abcdef";
    let ev_id = "99999999999949998999999999999991";
    let tx_ev_id = "99999999999949998999999999999992";

    store
        .ingest(vec![json!({
            "event_id": ev_id,
            "level": "error",
            "contexts": {"trace": {"trace_id": trace_id}},
            "exception": {"values": [{
                "type": "ActiveRecord::StatementTimeout",
                "value": "canceling statement due to statement timeout",
                "stacktrace": {"frames": [{"filename": "app/controllers/orders_controller.rb", "function": "create", "lineno": 27, "in_app": true}]}
            }]}
        })])
        .unwrap();

    let mut hist = LatencyHistogram::default();
    hist.record_us(1_500_000);
    let raw_tx =
        json!({"event_id": tx_ev_id, "transaction": "OrdersController#create", "spans": []})
            .to_string();
    store
        .flush_apm_batch(&ApmFlushBatch {
            rollups: vec![ApmRollupDelta {
                project_id: 1,
                environment: "production".into(),
                transaction_name: "OrdersController#create".into(),
                handler_name: Some("OrdersController#create".into()),
                route_name: Some("POST /orders".into()),
                op: "http.server".into(),
                platform: "ruby".into(),
                bucket_minute: minute,
                count: 5,
                error_count: 1,
                n_plus_one_count: 2,
                sum_duration_us: 7_500_000,
                sum_db_us: 5_000_000,
                sum_view_us: 500_000,
                sum_cache_us: 0,
                sum_http_us: 0,
                sum_app_us: 2_000_000,
                sum_allocations: 1000,
                approx_alloc_count: 0,
                sum_gc_us: 0,
                weighted_count: 5.0,
                weighted_error_count: 1.0,
                weighted_n_plus_one_count: 2.0,
                weighted_duration_us: 7_500_000.0,
                weighted_db_us: 5_000_000.0,
                weighted_view_us: 500_000.0,
                weighted_cache_us: 0.0,
                weighted_http_us: 0.0,
                weighted_app_us: 2_000_000.0,
                weighted_allocations: 1000.0,
                weighted_gc_us: 0.0,
                histogram: hist,
            }],
            sql_rollups: vec![ApmSqlRollupDelta {
                project_id: 1,
                environment: "production".into(),
                transaction_name: "OrdersController#create".into(),
                sql_fingerprint: "cafebabe12345678".into(),
                bucket_minute: minute,
                sample_sql: "SELECT * FROM line_items WHERE order_id = ?".into(),
                source_location: Some("app/models/order.rb:19".into()),
                call_stack_json: None,
                exec_count: 20,
                tx_count: 2,
                n_plus_one_tx_count: 2,
                sum_duration_us: 3_000_000,
                weighted_exec_count: 20.0,
                weighted_tx_count: 2.0,
                weighted_n_plus_one_tx_count: 2.0,
                weighted_duration_us: 3_000_000.0,
            }],
            traces: vec![ApmTraceRecord {
                event_id: tx_ev_id.into(),
                project_id: 1,
                trace_id: Some(trace_id.into()),
                transaction_name: "OrdersController#create".into(),
                handler_name: Some("OrdersController#create".into()),
                route_name: Some("POST /orders".into()),
                segment: "error".into(),
                environment: "production".into(),
                release_name: Some("shop@2.0".into()),
                platform: "ruby".into(),
                op: "http.server".into(),
                status: "internal_error".into(),
                timestamp_ms: now_ms,
                duration_us: 1_500_000,
                db_us: 1_000_000,
                view_us: 100_000,
                cache_us: 0,
                http_us: 0,
                app_us: 400_000,
                span_count: 22,
                allocations: 0,
                allocations_approximate: false,
                gc_us: 0,
                has_n_plus_one: true,
                sample_reason: "error".into(),
                sample_weight: 1.0,
                payload_zstd: zstd::bulk::compress(raw_tx.as_bytes(), 1).unwrap(),
            }],
            ..Default::default()
        })
        .unwrap();

    let issues = store.issues(10, 0).unwrap();
    let err_issue_id = issues["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["category"] == "error")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    (keys.api_token, trace_id.to_owned(), err_issue_id)
}

async fn spawn_store_http_adapter(
    dir: &Path,
    expected_token: String,
) -> (String, tokio::task::JoinHandle<()>) {
    let store = Arc::new(Mutex::new(Store::open(dir).unwrap()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let st = store.clone();
            let tok = expected_token.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let hdrs = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdrs.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(hend) = header_end
                        && buf.len() >= hend + content_len
                    {
                        break;
                    }
                }
                let hend = header_end.unwrap();
                let hdr_text = String::from_utf8_lossy(&buf[..hend]);
                let mut lines = hdr_text.lines();
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let target = parts.next().unwrap_or("/");
                let mut auth_ok = false;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("authorization")
                        && v.trim() == format!("Bearer {tok}")
                    {
                        auth_ok = true;
                    }
                }
                let body_bytes = &buf[hend..hend + content_len];
                let (path, qs) = target.split_once('?').unwrap_or((target, ""));
                let params: HashMap<String, String> = url::form_urlencoded::parse(qs.as_bytes())
                    .into_owned()
                    .collect();
                let pid = params
                    .get("project_id")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(1);
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as i64;
                let since_ms = params
                    .get("since_ms")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(now - 3_600_000);
                let until_ms = params
                    .get("until_ms")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(now);

                let (status, payload) = if path == "/health/ready" {
                    ("200 OK", json!({"status":"ok"}))
                } else if !auth_ok {
                    ("401 Unauthorized", json!({"error":"unauthorized"}))
                } else {
                    let mut guard = st.lock().unwrap();
                    match (method, path) {
                        ("GET", "/api/v1/capabilities") => ("200 OK", json!({"schema_version":9})),
                        ("GET", "/api/v1/deploys") => (
                            "200 OK",
                            guard
                                .list_deploys(&oxi_catalog::apm::DeployListQuery {
                                    project_id: pid,
                                    environment: params.get("environment").cloned(),
                                    since_ms,
                                    until_ms,
                                    limit: 20,
                                })
                                .unwrap(),
                        ),
                        ("POST", "/api/v1/deploys") => {
                            let body: Value =
                                serde_json::from_slice(body_bytes).unwrap_or_default();
                            (
                                "201 Created",
                                guard
                                    .record_deploy(&oxi_catalog::apm::RecordDeployInput {
                                        project_id: body["project_id"].as_i64().unwrap_or(pid),
                                        environment: body["environment"]
                                            .as_str()
                                            .unwrap_or("production")
                                            .to_owned(),
                                        release_name: body["release"]
                                            .as_str()
                                            .unwrap_or("shop@2.1")
                                            .to_owned(),
                                        deployed_at_ms: body["deployed_at_ms"].as_i64(),
                                        git_sha: body["git_sha"].as_str().map(str::to_owned),
                                        description: body["description"]
                                            .as_str()
                                            .map(str::to_owned),
                                    })
                                    .unwrap(),
                            )
                        }
                        ("GET", "/api/v1/apm/trends") => (
                            "200 OK",
                            guard
                                .apm_latency_trends(&oxi_catalog::apm::LatencyTrendsQuery {
                                    project_id: pid,
                                    environment: params.get("environment").cloned(),
                                    transaction_name: params.get("transaction").cloned(),
                                    segment: params.get("segment").cloned(),
                                    since_ms,
                                    until_ms,
                                    bucket_minutes: None,
                                })
                                .unwrap(),
                        ),
                        ("GET", "/api/v1/queue") => ("200 OK", guard.queue_stats().unwrap()),
                        ("GET", "/api/v1/projects") => {
                            ("200 OK", json!({"items": guard.projects().unwrap()}))
                        }
                        ("GET", "/api/v1/diagnose") => (
                            "200 OK",
                            guard
                                .diagnose(&DiagnoseQuery {
                                    project_id: pid,
                                    environment: params
                                        .get("env")
                                        .or_else(|| params.get("environment"))
                                        .cloned(),
                                    since_ms,
                                    until_ms,
                                })
                                .unwrap(),
                        ),
                        ("GET", "/api/v1/logs") => (
                            "200 OK",
                            guard
                                .query_logs(&LogListQuery {
                                    project_id: pid,
                                    environment: params.get("environment").cloned(),
                                    service_name: params.get("service").cloned(),
                                    level: params.get("level").cloned(),
                                    trace_id: params.get("trace_id").cloned(),
                                    span_id: params.get("span_id").cloned(),
                                    pattern_fingerprint: params.get("pattern").cloned(),
                                    search: params.get("search").cloned(),
                                    since_ms,
                                    until_ms,
                                    limit: params
                                        .get("limit")
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(50),
                                    offset: params
                                        .get("offset")
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(0),
                                })
                                .unwrap(),
                        ),
                        ("GET", "/api/v1/logs/patterns") => (
                            "200 OK",
                            guard
                                .log_patterns(&LogPatternQuery {
                                    project_id: pid,
                                    environment: params.get("environment").cloned(),
                                    service_name: params.get("service").cloned(),
                                    level: params.get("level").cloned(),
                                    since_ms,
                                    until_ms,
                                    limit: 20,
                                })
                                .unwrap(),
                        ),
                        ("GET", "/api/v1/logs/stats") => (
                            "200 OK",
                            guard
                                .log_stats(&LogStatsQuery {
                                    project_id: pid,
                                    environment: params.get("environment").cloned(),
                                    service_name: params.get("service").cloned(),
                                    since_ms,
                                    until_ms,
                                })
                                .unwrap(),
                        ),
                        ("POST", "/api/v1/logs/ingest") => {
                            let req: Value = serde_json::from_slice(body_bytes).unwrap();
                            let logs: Vec<oxi_ingest::logs::ExtractedLog> =
                                serde_json::from_value(req["logs"].clone()).unwrap();
                            ("200 OK", guard.ingest_logs(pid, &logs).unwrap())
                        }
                        ("GET", p)
                            if p.starts_with("/api/v1/issues/") && p.ends_with("/context") =>
                        {
                            let id = p
                                .trim_start_matches("/api/v1/issues/")
                                .trim_end_matches("/context");
                            match guard.issue_context(id).unwrap() {
                                Some(v) => ("200 OK", v),
                                None => ("404 Not Found", json!({"error":"issue not found"})),
                            }
                        }
                        ("POST", p)
                            if p.starts_with("/api/v1/issues/") && p.ends_with("/status") =>
                        {
                            let id = p
                                .trim_start_matches("/api/v1/issues/")
                                .trim_end_matches("/status");
                            let req: Value = serde_json::from_slice(body_bytes).unwrap();
                            match guard
                                .update_issue_status(id, req["status"].as_str().unwrap())
                                .unwrap()
                            {
                                Some(v) => ("200 OK", v),
                                None => ("404 Not Found", json!({"error":"issue not found"})),
                            }
                        }
                        ("GET", p) if p.starts_with("/api/v1/apm/traces/") => {
                            let id = p.trim_start_matches("/api/v1/apm/traces/");
                            match guard.apm_trace(id).unwrap() {
                                Some(v) => ("200 OK", v),
                                None => ("404 Not Found", json!({"error":"trace not found"})),
                            }
                        }
                        ("GET", "/api/v1/apm/n-plus-one") => (
                            "200 OK",
                            guard
                                .apm_n_plus_one(pid, None, since_ms, until_ms, 20)
                                .unwrap(),
                        ),
                        ("GET", "/api/v1/releases") => (
                            "200 OK",
                            guard
                                .release_health(pid, None, since_ms, until_ms, 20)
                                .unwrap(),
                        ),
                        ("GET", "/api/v1/monitors") => {
                            ("200 OK", guard.cron_monitors(pid, None, 20).unwrap())
                        }
                        ("GET", "/api/v1/issues") => (
                            "200 OK",
                            guard
                                .issues_filtered(&oxi_catalog::IssueListQuery {
                                    project_id: Some(pid),
                                    status: params.get("status").cloned(),
                                    category: params.get("category").cloned(),
                                    limit: 20,
                                    offset: 0,
                                })
                                .unwrap(),
                        ),
                        ("GET", p) if p.starts_with("/api/v1/issues/") => {
                            let id = p.trim_start_matches("/api/v1/issues/");
                            match guard.issue(id).unwrap() {
                                Some(v) => ("200 OK", v),
                                None => ("404 Not Found", json!({"error":"issue not found"})),
                            }
                        }
                        ("GET", p) if p.starts_with("/api/v1/events/") => {
                            let id = p.trim_start_matches("/api/v1/events/");
                            match guard.event(id).unwrap() {
                                Some(v) => ("200 OK", v),
                                None => ("404 Not Found", json!({"error":"event not found"})),
                            }
                        }
                        ("POST", "/api/v1/projects") => {
                            let req: Value = serde_json::from_slice(body_bytes).unwrap();
                            let p = guard
                                .create_project(
                                    req["slug"].as_str().unwrap(),
                                    req["name"].as_str().unwrap_or(""),
                                )
                                .unwrap();
                            (
                                "201 Created",
                                json!({
                                    "project": p,
                                    "dsn": format!("http://{}@localhost/{}", p.ingest_key, p.id)
                                }),
                            )
                        }
                        ("GET", "/api/v1/apm/endpoints") => (
                            "200 OK",
                            guard
                                .apm_endpoints(&oxi_catalog::apm::EndpointListQuery {
                                    project_id: pid,
                                    environment: None,
                                    op_class: "all".into(),
                                    since_ms,
                                    until_ms,
                                    sort: "impact".into(),
                                    limit: 20,
                                })
                                .unwrap(),
                        ),
                        ("GET", "/api/v1/apm/endpoints/detail") => match guard
                            .apm_endpoint_detail_with_options(
                                &oxi_catalog::apm::EndpointDetailQuery {
                                    project_id: pid,
                                    environment: None,
                                    transaction_name: params
                                        .get("transaction")
                                        .cloned()
                                        .unwrap_or_default(),
                                    since_ms,
                                    until_ms,
                                },
                                params.get("segment").map(String::as_str),
                                &oxi_catalog::apm::AggregateTraceOptions {
                                    latency_range: params
                                        .get("latency_range")
                                        .cloned()
                                        .unwrap_or_else(|| "full".into()),
                                    node_id: params.get("node_id").and_then(|s| s.parse().ok()),
                                    depth: params
                                        .get("depth")
                                        .and_then(|s| s.parse().ok())
                                        .unwrap_or(2),
                                },
                            )
                            .unwrap()
                        {
                            Some(v) => ("200 OK", v),
                            None => ("404 Not Found", json!({"error":"not found"})),
                        },
                        ("GET", "/api/v1/apm/endpoints/trace-node") => match guard
                            .apm_endpoint_trace_node(&oxi_catalog::apm::TraceNodeDetailQuery {
                                project_id: pid,
                                environment: None,
                                transaction_name: params
                                    .get("transaction")
                                    .cloned()
                                    .unwrap_or_default(),
                                segment: params.get("segment").cloned(),
                                latency_range: params
                                    .get("latency_range")
                                    .cloned()
                                    .unwrap_or_else(|| "full".into()),
                                node_id: params
                                    .get("node_id")
                                    .and_then(|s| s.parse().ok())
                                    .unwrap_or(0),
                                since_ms,
                                until_ms,
                            })
                            .unwrap()
                        {
                            Some(v) => ("200 OK", v),
                            None => ("404 Not Found", json!({"error":"not found"})),
                        },
                        ("POST", "/api/v1/apm/flush") => ("200 OK", json!({"status":"flushed"})),
                        _ => ("404 Not Found", json!({"error":"not found"})),
                    }
                };
                let body = payload.to_string();
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oxi_cli_local_and_remote_agent_workflows_and_logs() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let cfg_dir = tmp.path().join("cfg");
    let (token, trace_id, err_issue_id) = seed_rich_store(&data_dir);

    // 1. `oxi schema`
    let sch = oxi(&cfg_dir).arg("schema").output().unwrap();
    assert!(sch.status.success());
    let sch_v: Value = serde_json::from_slice(&sch.stdout).unwrap();
    assert_eq!(sch_v["cli"], "oxi");

    // 2. Local mode: `logs send --stdin`, `logs query`, `logs patterns`, `logs stats`, `diagnose`, `--format md`, `--max-bytes`
    let mut send_child = oxi(&cfg_dir)
        .args([
            "--data-dir",
            data_dir.to_str().unwrap(),
            "logs",
            "send",
            "--stdin",
            "--service",
            "rails-shop",
            "--trace-id",
            &trace_id,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    send_child
        .stdin
        .take()
        .unwrap()
        .write_all(
            concat!(
                "ERROR DB timeout on order 101\n",
                "ERROR DB timeout on order 202\n",
                "{\"level\":\"warn\",\"msg\":\"Redis retry attempt 2\"}\n"
            )
            .as_bytes(),
        )
        .unwrap();
    let send_out = send_child.wait_with_output().unwrap();
    assert!(send_out.status.success());
    let send_v: Value = serde_json::from_slice(&send_out.stdout).unwrap();
    assert_eq!(send_v["accepted"], 3);

    let pats = oxi(&cfg_dir)
        .args([
            "--data-dir",
            data_dir.to_str().unwrap(),
            "logs",
            "patterns",
            "--level",
            "error+",
        ])
        .output()
        .unwrap();
    assert!(pats.status.success());
    let pats_v: Value = serde_json::from_slice(&pats.stdout).unwrap();
    assert_eq!(pats_v["items"][0]["count"], 2);

    let stats = oxi(&cfg_dir)
        .args(["--data-dir", data_dir.to_str().unwrap(), "logs", "stats"])
        .output()
        .unwrap();
    assert!(stats.status.success());
    let stats_v: Value = serde_json::from_slice(&stats.stdout).unwrap();
    assert_eq!(stats_v["total_logs"], 3);
    assert_eq!(stats_v["error_logs"], 2);

    // Truncated JSON remains valid JSON, and `--format md` outputs concise Markdown
    let trunc = oxi(&cfg_dir)
        .args([
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--max-bytes",
            "260",
            "logs",
            "query",
        ])
        .output()
        .unwrap();
    assert!(trunc.status.success());
    let trunc_v: Value = serde_json::from_slice(&trunc.stdout).unwrap();
    assert_eq!(trunc_v["truncated"], true);

    let md = oxi(&cfg_dir)
        .args([
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--format",
            "md",
            "diagnose",
        ])
        .output()
        .unwrap();
    assert!(md.status.success());
    let md_s = String::from_utf8(md.stdout).unwrap();
    assert!(md_s.contains("## Oxiscope Diagnose:"));
    assert!(md_s.contains("### Findings"));

    let tail = oxi(&cfg_dir)
        .args([
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--format",
            "jsonl",
            "logs",
            "tail",
            "--duration-secs",
            "1",
            "--interval-ms",
            "200",
        ])
        .output()
        .unwrap();
    assert!(tail.status.success());
    let tail_lines: Vec<Value> = String::from_utf8(tail.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(tail_lines.len(), 3);

    // 3. Remote HTTP profile workflow (`auth login`, implicit remote routing without `--data-dir`, `diagnose`, `issue context/resolve/reopen`, `trace`, `endpoint`, `logs send`)
    let (url, server_handle) = spawn_store_http_adapter(&data_dir, token.clone()).await;

    let login = oxi(&cfg_dir)
        .args([
            "auth", "login", "--url", &url, "--token", &token, "--name", "staging",
        ])
        .output()
        .unwrap();
    assert!(login.status.success());

    let auth_list = oxi(&cfg_dir).args(["auth", "list"]).output().unwrap();
    let list_v: Value = serde_json::from_slice(&auth_list.stdout).unwrap();
    assert_eq!(list_v["active"], "staging");
    assert!(
        !list_v["items"][0]["token"]
            .as_str()
            .unwrap()
            .contains(&token)
    );

    // Notice NO `--data-dir` and NO `--url`: resolves automatically to active remote profile!
    let status = oxi(&cfg_dir).arg("status").output().unwrap();
    assert!(status.status.success());
    let status_v: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status_v["mode"], "remote");

    let remote_ctx = oxi(&cfg_dir)
        .args(["issue", "context", &err_issue_id])
        .output()
        .unwrap();
    assert!(remote_ctx.status.success());
    let ctx_v: Value = serde_json::from_slice(&remote_ctx.stdout).unwrap();
    assert_eq!(ctx_v["correlated_logs"].as_array().unwrap().len(), 3);
    assert_eq!(
        ctx_v["linked_trace"]["transaction"],
        "OrdersController#create"
    );

    let res_out = oxi(&cfg_dir)
        .args(["issue", "resolve", &err_issue_id])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&res_out.stdout).unwrap()["status"],
        "resolved"
    );
    let reop_out = oxi(&cfg_dir)
        .args(["issue", "reopen", &err_issue_id])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reop_out.stdout).unwrap()["status"],
        "unresolved"
    );

    let tr = oxi(&cfg_dir).args(["trace", &trace_id]).output().unwrap();
    assert!(tr.status.success());
    let tr_v: Value = serde_json::from_slice(&tr.stdout).unwrap();
    assert_eq!(tr_v["correlated_logs"].as_array().unwrap().len(), 3);

    let ep_detail = oxi(&cfg_dir)
        .args(["endpoint", "OrdersController#create"])
        .output()
        .unwrap();
    assert!(ep_detail.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&ep_detail.stdout).unwrap()["count"],
        5
    );

    let remote_send = oxi(&cfg_dir)
        .args([
            "logs",
            "send",
            "WARN remote cli shipped warning",
            "--service",
            "cli-probe",
        ])
        .output()
        .unwrap();
    assert!(remote_send.status.success());

    let health = oxi(&cfg_dir).arg("healthcheck").output().unwrap();
    assert!(health.status.success());

    // Cover remaining subcommands and Markdown views cleanly
    for extra in [
        vec!["auth", "status"],
        vec!["auth", "use", "staging"],
        vec!["--format", "md", "logs", "patterns"],
        vec!["--format", "md", "logs", "stats"],
        vec!["--format", "md", "logs", "query"],
        vec!["--format", "md", "issue", "context", &err_issue_id],
        vec!["--format", "md", "endpoints"],
        vec![
            "--format",
            "md",
            "endpoint",
            "OrdersController#create",
            "--latency-range",
            "slowest",
        ],
        vec![
            "--format",
            "md",
            "trace-node",
            "OrdersController#create",
            "0",
        ],
        vec!["--format", "md", "issues"],
        vec!["--format", "md", "trace", &trace_id],
        vec!["n-plus-one"],
        vec!["releases"],
        vec!["deploy-create", "shop@2.1", "--sha", "deadbeef"],
        vec!["--format", "md", "deploys"],
        vec!["--format", "md", "trends"],
        vec!["monitors"],
        vec!["flush"],
        vec!["queue"],
        vec!["projects"],
        vec!["project-create", "mobile-app", "--name", "Mobile"],
        vec!["issue", "list"],
        vec!["issue", "get", &err_issue_id],
        vec!["issue", "ignore", &err_issue_id],
        vec!["issue", "reopen", &err_issue_id],
    ] {
        let out = oxi(&cfg_dir).args(&extra).output().unwrap();
        assert!(
            out.status.success(),
            "cmd {:?} failed: {}",
            extra,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Remote stdio MCP via `oxi mcp --allow-writes` exercising all 15 McpBackend methods
    let mcp_calls: Vec<(&str, Value)> = vec![
        ("get_ingestion_status", json!({})),
        ("list_projects", json!({})),
        ("diagnose", json!({"project_id": 1})),
        ("list_issues", json!({"project_id": 1})),
        ("get_issue_context", json!({"issue_id": err_issue_id})),
        (
            "update_issue_status",
            json!({"issue_id": err_issue_id, "status": "resolved"}),
        ),
        ("get_event", json!({"event_id": "missing"})),
        ("list_endpoints", json!({"project_id": 1})),
        (
            "get_endpoint_detail",
            json!({"transaction": "OrdersController#create", "latency_range": "slowest"}),
        ),
        (
            "get_trace_node_detail",
            json!({"transaction": "OrdersController#create", "node_id": 0}),
        ),
        ("list_n_plus_one", json!({"project_id": 1})),
        ("get_trace", json!({"trace_id": trace_id})),
        ("list_releases", json!({"project_id": 1})),
        ("list_deploys", json!({"project_id": 1})),
        ("get_latency_trends", json!({"project_id": 1})),
        ("list_monitors", json!({"project_id": 1})),
        ("query_logs", json!({"project_id": 1})),
        ("list_log_patterns", json!({"project_id": 1})),
    ];
    let mut mcp_input = String::from(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-11-25\",\"capabilities\":{},\"clientInfo\":{\"name\":\"oxi-e2e\",\"version\":\"1.0\"}}}\n\
         {\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
    );
    for (idx, (tool_name, args)) in mcp_calls.iter().enumerate() {
        let req_id = idx + 2;
        mcp_input.push_str(&format!(
            "{}\n",
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools/call",
                "params": { "name": tool_name, "arguments": args }
            })
        ));
    }

    let mut mcp_child = oxi(&cfg_dir)
        .args(["mcp", "--allow-writes"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    mcp_child
        .stdin
        .take()
        .unwrap()
        .write_all(mcp_input.as_bytes())
        .unwrap();
    let mcp_out = mcp_child.wait_with_output().unwrap();
    assert!(
        mcp_out.status.success(),
        "remote oxi mcp failed: {}",
        String::from_utf8_lossy(&mcp_out.stderr)
    );
    let mcp_lines: Vec<Value> = String::from_utf8(mcp_out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(mcp_lines.len(), 1 + mcp_calls.len());
    for (idx, (tool_name, _)) in mcp_calls.iter().enumerate() {
        let req_id = (idx + 2) as i64;
        let reply = mcp_lines
            .iter()
            .find(|l| l["id"].as_i64() == Some(req_id))
            .unwrap_or_else(|| panic!("missing reply for {tool_name} id={req_id}"));
        let expected_err = *tool_name == "get_event";
        assert_eq!(
            reply["result"]["isError"], expected_err,
            "unexpected isError for {tool_name}: {reply}"
        );
        if *tool_name == "list_projects" {
            assert!(
                !reply["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("ingest_key")
            );
        }
    }

    let logout = oxi(&cfg_dir)
        .args(["auth", "logout", "--all"])
        .output()
        .unwrap();
    assert!(logout.status.success());

    let snap_path = data_dir.join("backup-snap.sqlite");
    let backup_out = oxi(&cfg_dir)
        .args([
            "--data-dir",
            data_dir.to_str().unwrap(),
            "backup",
            snap_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        backup_out.status.success(),
        "oxi backup failed: {}",
        String::from_utf8_lossy(&backup_out.stderr)
    );
    let backup_json: Value = serde_json::from_slice(&backup_out.stdout).unwrap();
    assert_eq!(backup_json["status"], "ok");
    assert!(backup_json["bytes"].as_u64().unwrap() > 0);
    assert!(snap_path.is_file());

    server_handle.abort();
}
