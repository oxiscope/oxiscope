//! High-scale open-loop Rails APM + Error ingestion benchmark.
//! Models real `sentry-rails` multi-span envelopes (including gzipped >30 KiB N+1 traces),
//! concurrent dashboard read queries, and exact rollup + error reconciliation.

use anyhow::{Context, Result, ensure};
use clap::Args;
use flate2::{Compression, write::GzEncoder};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};

#[derive(Args, Clone)]
pub struct Options {
    #[arg(long)]
    pub base_url: String,
    #[arg(long)]
    pub config: Option<PathBuf>,
    #[arg(long)]
    pub dsn: Option<String>,
    #[arg(long)]
    pub read_token: Option<String>,
    #[arg(long, default_value_t = 50)]
    pub rate: usize,
    #[arg(long, default_value_t = 20)]
    pub seconds: usize,
    #[arg(long, default_value_t = 128)]
    pub concurrency: usize,
    /// Send 1 error event every N requests (0 disables error events).
    #[arg(long, default_value_t = 500)]
    pub error_every: usize,
    #[arg(long, default_value_t = 10)]
    pub timeout_secs: u64,
    #[arg(long, default_value_t = 120)]
    pub drain_timeout_secs: u64,
    #[arg(long)]
    pub ca_cert: Option<PathBuf>,
    #[arg(long)]
    pub report: Option<PathBuf>,
}

impl Options {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=100_000).contains(&self.rate),
            "rate must be 1..=100000"
        );
        ensure!(
            (1..=3600).contains(&self.seconds),
            "seconds must be 1..=3600"
        );
        ensure!(
            (1..=4096).contains(&self.concurrency),
            "concurrency must be 1..=4096"
        );
        ensure!(
            (1..=60).contains(&self.timeout_secs),
            "timeout-secs must be 1..=60"
        );
        if self.ca_cert.is_some() {
            ensure!(
                self.base_url.trim_start().starts_with("https://"),
                "--ca-cert requires an https:// --base-url"
            );
        }
        Ok(())
    }
}

fn build_http_client(options: &Options) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(options.timeout_secs))
        .pool_max_idle_per_host(options.concurrency.min(1024));
    if let Some(ca_path) = &options.ca_cert {
        ensure!(
            options.base_url.trim_start().starts_with("https://"),
            "--ca-cert requires an https:// --base-url"
        );
        let pem = std::fs::read(ca_path)
            .with_context(|| format!("read CA cert {}", ca_path.display()))?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .with_context(|| format!("parse CA cert bundle {}", ca_path.display()))?;
        ensure!(
            !certs.is_empty(),
            "CA cert bundle {} contains no certificates",
            ca_path.display()
        );
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder.build().context("init benchmark http client")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TargetRoute {
    Envelope,
    Tunnel,
    OtlpProto,
}

#[derive(Clone)]
struct Template {
    body: axum_bytes::Bytes,
    route: TargetRoute,
    gzip: bool,
    uncompressed_bytes: usize,
}

mod axum_bytes {
    pub use reqwest::Body;
    #[derive(Clone)]
    pub struct Bytes(pub std::sync::Arc<Vec<u8>>);
    impl Bytes {
        pub fn from_vec(v: Vec<u8>) -> Self {
            Self(std::sync::Arc::new(v))
        }
        pub fn to_body(&self) -> Body {
            Body::from(self.0.as_ref().clone())
        }
        pub fn len(&self) -> usize {
            self.0.len()
        }
    }
}

struct Latencies {
    bins: Vec<u64>,
    count: u64,
    max: f64,
}
impl Default for Latencies {
    fn default() -> Self {
        Self {
            bins: vec![0; 600_002],
            count: 0,
            max: 0.0,
        }
    }
}
impl Latencies {
    fn record(&mut self, ms: f64) {
        let index = ((ms * 10.0).ceil() as usize).min(self.bins.len() - 1);
        self.bins[index] += 1;
        self.count += 1;
        self.max = self.max.max(ms);
    }
    fn report(&self) -> Value {
        if self.count == 0 {
            return Value::Null;
        }
        let pct = |p: u64| {
            let target = (self.count * p).div_ceil(100);
            let mut seen = 0;
            for (i, n) in self.bins.iter().enumerate() {
                seen += n;
                if seen >= target {
                    return if i == self.bins.len() - 1 {
                        Value::Null
                    } else {
                        json!((i as f64 / 10.0).min(self.max))
                    };
                }
            }
            json!(self.max)
        };
        json!({
            "count": self.count,
            "p50": pct(50),
            "p95": pct(95),
            "p99": pct(99),
            "max": (self.max * 100.0).round() / 100.0,
        })
    }
}

#[derive(Default)]
struct Stats {
    ack_tx: usize,
    ack_err: usize,
    http_429: usize,
    http_503: usize,
    other_rejected: usize,
    ambiguous: usize,
    missed: usize,
    outcomes: BTreeMap<String, usize>,
    ack_latencies: Latencies,
    wire_bytes: u64,
    decoded_bytes: u64,
}

fn build_fullstack_template_pool(now_s: f64, dsn: &str) -> Result<Vec<Template>> {
    let mut pool = Vec::with_capacity(100);
    // 35% Rails Web (legacy transaction + periodic session aggregate)
    for i in 0..35 {
        let ep = format!("ProductsController#action_{}", i % 15);
        pool.push(make_tx_template(
            &ep,
            "http.server",
            10,
            false,
            now_s,
            false,
            i % 10 == 0,
            false,
        )?);
    }
    // 10% Rails Heavy Gzipped N+1 (90 spans, gzipped)
    for i in 0..10 {
        let ep = format!("ReportsController#heavy_n1_{}", i % 2);
        pool.push(make_tx_template(
            &ep,
            "http.server",
            90,
            true,
            now_s,
            true,
            false,
            false,
        )?);
    }
    // 15% Sidekiq Jobs (queue.sidekiq + periodic check_in)
    for i in 0..15 {
        let ep = if i % 2 == 0 {
            "Sidekiq/OrderFulfillmentWorker"
        } else {
            "Sidekiq/InvoiceMailerWorker"
        };
        pool.push(make_tx_template(
            ep,
            "queue.sidekiq",
            6,
            false,
            now_s,
            false,
            false,
            i % 5 == 0,
        )?);
    }
    // 20% Next.js Server Sentry v11 SpanStreaming v2 (node)
    for i in 0..20 {
        let ep = format!("GET /api/orders/{}", i % 8);
        pool.push(make_span_v2_template(&ep, now_s, None)?);
    }
    // 10% Next.js Browser via /api/tunnel (SpanStreaming v2 pageload + session)
    for i in 0..10 {
        let ep = format!("/products/{}", i % 5);
        pool.push(make_span_v2_template(&ep, now_s, Some(dsn))?);
    }
    // 10% Native OTLP Binary Protobuf (/v1/traces)
    let now_ns = (now_s.max(0.0) as u64) * 1_000_000_000;
    for i in 0..10 {
        let ep = format!("/api/otlp-sync/{}", i % 4);
        let bytes = oxi_ingest::otlp::encode_sample_otlp_trace_proto(&ep, "nextjs-web", now_ns, 6);
        let len = bytes.len();
        pool.push(Template {
            body: axum_bytes::Bytes::from_vec(bytes),
            route: TargetRoute::OtlpProto,
            gzip: false,
            uncompressed_bytes: len,
        });
    }
    Ok(pool)
}

fn make_span_v2_template(tx_name: &str, now_s: f64, tunnel_dsn: Option<&str>) -> Result<Template> {
    let is_browser = tunnel_dsn.is_some();
    let op = if is_browser {
        "pageload"
    } else {
        "http.server"
    };
    let sdk = if is_browser {
        "sentry.javascript.browser"
    } else {
        "sentry.javascript.node"
    };
    let release = if is_browser {
        "nextjs-web@bench"
    } else {
        "nextjs-api@bench"
    };
    let dur_s = 0.032;
    let start_s = now_s - dur_s;
    let seg_id = "9ae145610f5a6948";
    let trace_id = "fc9818a3c02c48529a6637071b6268d2";
    let mut items = vec![json!({
        "name": tx_name,
        "span_id": seg_id,
        "trace_id": trace_id,
        "start_timestamp": start_s,
        "end_timestamp": now_s,
        "is_segment": true,
        "status": "ok",
        "attributes": {
            "sentry.op": {"value": op, "type": "string"},
            "sentry.segment.name": {"value": tx_name, "type": "string"},
            "sentry.segment.id": {"value": seg_id, "type": "string"},
            "sentry.sdk.name": {"value": sdk, "type": "string"},
            "sentry.release": {"value": release, "type": "string"},
            "sentry.environment": {"value": "production", "type": "string"}
        }
    })];
    for s in 0..8 {
        let t0 = start_s + (s as f64) * 0.003;
        let t1 = t0 + 0.002;
        let (child_op, name) = if is_browser {
            ("ui.react.render", format!("ComponentRender_{s}"))
        } else if s == 0 {
            (
                "http.client",
                "POST https://inventory.example.test/check".to_owned(),
            )
        } else {
            (
                "db.prisma",
                format!(
                    "SELECT \"products\".* FROM \"products\" WHERE \"id\" = {} LIMIT 1",
                    (s % 4) + 1
                ),
            )
        };
        items.push(json!({
            "name": name,
            "span_id": format!("{:016x}", s + 10),
            "trace_id": trace_id,
            "parent_span_id": seg_id,
            "start_timestamp": t0,
            "end_timestamp": t1,
            "is_segment": false,
            "status": "ok",
            "attributes": {
                "sentry.op": {"value": child_op, "type": "string"},
                "sentry.segment.id": {"value": seg_id, "type": "string"}
            }
        }));
    }
    let span_json = json!({ "version": 2, "items": items }).to_string();
    let header = match tunnel_dsn {
        Some(dsn) => json!({ "dsn": dsn, "sdk": { "name": sdk, "version": "11.8.0" } }),
        None => json!({ "sdk": { "name": sdk, "version": "11.8.0" } }),
    };
    let mut envelope = format!(
        "{header}\n{{\"type\":\"span\",\"length\":{}}}\n{span_json}\n",
        span_json.len()
    );
    if is_browser {
        let sess = json!({
            "init": true,
            "status": "ok",
            "started": now_s,
            "attrs": { "release": release, "environment": "production" }
        })
        .to_string();
        envelope.push_str(&format!(
            "{{\"type\":\"session\",\"length\":{}}}\n{sess}\n",
            sess.len()
        ));
    }
    let len = envelope.len();
    Ok(Template {
        body: axum_bytes::Bytes::from_vec(envelope.into_bytes()),
        route: if is_browser {
            TargetRoute::Tunnel
        } else {
            TargetRoute::Envelope
        },
        gzip: false,
        uncompressed_bytes: len,
    })
}

#[allow(clippy::too_many_arguments)]
fn make_tx_template(
    tx_name: &str,
    op: &str,
    span_count: usize,
    n_plus_one: bool,
    now_s: f64,
    gzip: bool,
    with_session: bool,
    with_check_in: bool,
) -> Result<Template> {
    let mut spans = Vec::with_capacity(span_count);
    let dur_s = if n_plus_one { 0.145 } else { 0.024 };
    let start_s = now_s - dur_s;
    for s in 0..span_count {
        let t0 = start_s + (s as f64) * (dur_s / span_count as f64);
        let t1 = t0 + (dur_s / (span_count as f64 * 1.4));
        let (span_op, desc) = if n_plus_one {
            (
                "db.sql.active_record",
                "SELECT \"products\".* FROM \"products\" WHERE \"products\".\"id\" = 42 LIMIT 1"
                    .to_owned(),
            )
        } else if s == 0 {
            ("cache.read", format!("cache:{tx_name}"))
        } else if s % 4 == 0 {
            ("template.render", format!("app/views/{tx_name}.html.erb"))
        } else {
            (
                "db.sql.active_record",
                format!(
                    "SELECT \"items\".* FROM \"items\" WHERE \"items\".\"tenant_id\" = {} LIMIT 25",
                    (s % 7) + 1
                ),
            )
        };
        spans.push(json!({
            "op": span_op,
            "description": desc,
            "start_timestamp": t0,
            "timestamp": t1,
            "span_id": format!("{:016x}", s + 1),
            "trace_id": "1234567890abcdef1234567890abcdef",
            "data": {
                "cached": false,
                "filepath": "app/controllers/shop_controller.rb",
                "lineno": 20 + (s % 15)
            }
        }));
    }
    let tx_json = json!({
        "type": "transaction",
        "platform": "ruby",
        "transaction": tx_name,
        "environment": "production",
        "release": "rails-shop@bench",
        "start_timestamp": start_s,
        "timestamp": now_s,
        "contexts": {
            "trace": {
                "trace_id": "1234567890abcdef1234567890abcdef",
                "span_id": "0000000000000001",
                "op": op,
                "status": "ok"
            }
        },
        "spans": spans
    })
    .to_string();
    let mut envelope = format!(
        "{{\"sdk\":{{\"name\":\"sentry.ruby.rails\",\"version\":\"5.28.1\"}}}}\n{{\"type\":\"transaction\",\"length\":{}}}\n{}\n",
        tx_json.len(),
        tx_json
    );
    if with_session {
        let sessions = json!({
            "attrs": { "release": "rails-shop@bench", "environment": "production" },
            "aggregates": [{ "started": now_s, "exited": 10, "errored": 0, "crashed": 0 }]
        })
        .to_string();
        envelope.push_str(&format!(
            "{{\"type\":\"sessions\",\"length\":{}}}\n{}\n",
            sessions.len(),
            sessions
        ));
    }
    if with_check_in {
        let check_in = json!({
            "monitor_slug": "sidekiq-fulfillment-heartbeat",
            "status": "ok",
            "duration": 0.025,
            "environment": "production"
        })
        .to_string();
        envelope.push_str(&format!(
            "{{\"type\":\"check_in\",\"length\":{}}}\n{}\n",
            check_in.len(),
            check_in
        ));
    }
    let uncompressed_bytes = envelope.len();
    let wire = if gzip {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(envelope.as_bytes())?;
        enc.finish()?
    } else {
        envelope.into_bytes()
    };
    Ok(Template {
        body: axum_bytes::Bytes::from_vec(wire),
        route: TargetRoute::Envelope,
        gzip,
        uncompressed_bytes,
    })
}

fn load_credentials(options: &Options) -> Result<(String, String, String)> {
    let mut dsn = options.dsn.clone();
    let mut token = options.read_token.clone();
    if let Some(path) = &options.config {
        let v: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        if dsn.is_none() {
            dsn = v["dsn"].as_str().map(str::to_owned);
        }
        if token.is_none() {
            token = v["api_token"].as_str().map(str::to_owned);
        }
    }
    let dsn = dsn.context("--dsn or --config required")?;
    let token = token.context("--read-token or --config required")?;
    let parsed = reqwest::Url::parse(&dsn)?;
    let key = parsed.username().to_owned();
    let project = parsed.path().trim_matches('/').to_owned();
    ensure!(!key.is_empty() && !project.is_empty(), "invalid DSN format");
    Ok((key, project, token))
}

pub async fn run(root: &Path, options: Options) -> Result<()> {
    options.validate()?;
    let (ingest_key, project_id, api_token) = load_credentials(&options)?;
    let base = options.base_url.trim_end_matches('/').to_owned();
    let ingest_url = format!("{base}/api/{project_id}/envelope/?sentry_key={ingest_key}");
    let tunnel_url = format!("{base}/api/tunnel");
    let otlp_url = format!("{base}/v1/traces");
    let full_dsn = format!(
        "{}://{}@{}/{project_id}",
        reqwest::Url::parse(&base)?.scheme(),
        ingest_key,
        reqwest::Url::parse(&base)?.authority()
    );

    let client = build_http_client(&options)?;

    // Baseline indexed count before benchmark
    let pre_queue: Value = client
        .get(format!("{base}/api/v1/queue"))
        .bearer_auth(&api_token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let pre_indexed = pre_queue["indexed_events"].as_u64().unwrap_or(0);

    let now_s = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
    let run_since_ms = ((now_s - 60.0) * 1000.0) as i64;
    let pool = Arc::new(build_fullstack_template_pool(now_s, &full_dsn)?);

    let total_requests = options.rate * options.seconds;
    let stats = Arc::new(Mutex::new(Stats::default()));
    let read_latencies = Arc::new(Mutex::new(Latencies::default()));
    let sem = Arc::new(Semaphore::new(options.concurrency));
    let stop_readers = Arc::new(AtomicBool::new(false));
    let reader_errors = Arc::new(AtomicUsize::new(0));

    // Background dashboard reader simulating live OTel+Sentry UI queries during load
    let r_client = client.clone();
    let r_base = base.clone();
    let r_token = api_token.clone();
    let r_proj = project_id.clone();
    let r_lats = read_latencies.clone();
    let r_stop = stop_readers.clone();
    let r_errs = reader_errors.clone();
    let reader_task = tokio::spawn(async move {
        let mut step = 0usize;
        while !r_stop.load(Ordering::Relaxed) {
            let path = match step % 4 {
                0 => format!("/api/v1/apm/endpoints?project_id={r_proj}&limit=30"),
                1 => format!("/api/v1/apm/n-plus-one?project_id={r_proj}&limit=20"),
                2 => format!("/api/v1/issues?project_id={r_proj}&category=performance&limit=20"),
                _ => format!("/api/v1/releases?project_id={r_proj}&limit=20"),
            };
            step = step.wrapping_add(1);
            let t0 = Instant::now();
            let res = r_client
                .get(format!("{r_base}{path}"))
                .bearer_auth(&r_token)
                .send()
                .await;
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            match res {
                Ok(r) if r.status().is_success() => {
                    let _ = r.bytes().await;
                    r_lats.lock().unwrap().record(elapsed_ms);
                }
                _ => {
                    r_errs.fetch_add(1, Ordering::Relaxed);
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    });

    // Partition open-loop schedule across pacers so high rates (15k+ RPS) don't stall on one task
    let pacers = (options.rate / 500).clamp(1, 16);
    let started = Instant::now();
    let mut pacer_set = JoinSet::new();
    let seq_counter = Arc::new(AtomicUsize::new(0));

    for pacer_id in 0..pacers {
        let pool = pool.clone();
        let client = client.clone();
        let env_url = ingest_url.clone();
        let tun_url = tunnel_url.clone();
        let o_url = otlp_url.clone();
        let auth_bearer = format!("Bearer {ingest_key}");
        let sem = sem.clone();
        let stats = stats.clone();
        let seq_counter = seq_counter.clone();
        let rate = options.rate;
        let error_every = options.error_every;

        pacer_set.spawn(async move {
            let mut req_tasks = JoinSet::new();
            let mut idx = pacer_id;
            while idx < total_requests {
                let due = started + Duration::from_secs_f64(idx as f64 / rate as f64);
                let now = Instant::now();
                if due > now {
                    sleep_until(due).await;
                }
                let late = Instant::now().saturating_duration_since(due) > Duration::from_millis(25);
                let Ok(permit) = sem.clone().try_acquire_owned() else {
                    stats.lock().unwrap().missed += 1;
                    idx += pacers;
                    continue;
                };
                if late {
                    drop(permit);
                    stats.lock().unwrap().missed += 1;
                    idx += pacers;
                    continue;
                }

                let seq = seq_counter.fetch_add(1, Ordering::Relaxed);
                let is_error = error_every > 0 && seq.is_multiple_of(error_every);
                let tpl = &pool[idx % pool.len()];
                let (route, body, gzip, wire_len, dec_len) = if is_error {
                    let eid = format!("{:032x}", 0xE000_0000_u128 + seq as u128 + 1);
                    let ev = format!(
                        "{{\"event_id\":\"{eid}\"}}\n{{\"type\":\"event\"}}\n{{\"event_id\":\"{eid}\",\"message\":\"bench error {seq}\",\"contexts\":{{\"trace\":{{\"trace_id\":\"1234567890abcdef1234567890abcdef\"}}}}}}\n"
                    );
                    (
                        TargetRoute::Envelope,
                        reqwest::Body::from(ev.clone()),
                        false,
                        ev.len(),
                        ev.len(),
                    )
                } else {
                    (
                        tpl.route,
                        tpl.body.to_body(),
                        tpl.gzip,
                        tpl.body.len(),
                        tpl.uncompressed_bytes,
                    )
                };

                let client = client.clone();
                let target_url = match route {
                    TargetRoute::Envelope => env_url.clone(),
                    TargetRoute::Tunnel => tun_url.clone(),
                    TargetRoute::OtlpProto => o_url.clone(),
                };
                let auth_header = (route == TargetRoute::OtlpProto).then(|| auth_bearer.clone());
                let stats = stats.clone();
                req_tasks.spawn(async move {
                    let _permit = permit;
                    let mut req = client.post(&target_url).header(
                        "content-type",
                        match route {
                            TargetRoute::OtlpProto => "application/x-protobuf",
                            _ => "application/x-sentry-envelope",
                        },
                    );
                    if let Some(auth) = auth_header {
                        req = req.header("authorization", auth);
                    }
                    if gzip {
                        req = req.header("content-encoding", "gzip");
                    }
                    let t0 = Instant::now();
                    let resp = req.body(body).send().await;
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    let mut st = stats.lock().unwrap();
                    match resp {
                        Ok(r) => {
                            let status = r.status();
                            let code_key = status.as_u16().to_string();
                            *st.outcomes.entry(code_key).or_default() += 1;
                            if status == reqwest::StatusCode::OK {
                                if is_error {
                                    st.ack_err += 1;
                                } else {
                                    st.ack_tx += 1;
                                }
                                st.wire_bytes += wire_len as u64;
                                st.decoded_bytes += dec_len as u64;
                                st.ack_latencies.record(ms);
                            } else if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                                st.http_429 += 1;
                            } else if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                                st.http_503 += 1;
                            } else {
                                st.other_rejected += 1;
                            }
                        }
                        Err(_) => {
                            st.ambiguous += 1;
                            *st.outcomes.entry("transport_error".into()).or_default() += 1;
                        }
                    }
                });
                idx += pacers;
            }
            while req_tasks.join_next().await.is_some() {}
        });
    }
    while pacer_set.join_next().await.is_some() {}
    let elapsed_secs = started.elapsed().as_secs_f64();
    stop_readers.store(true, Ordering::Relaxed);
    let _ = reader_task.await;

    // Flush APM and drain error inbox
    client
        .post(format!("{base}/api/v1/apm/flush"))
        .bearer_auth(&api_token)
        .send()
        .await?
        .error_for_status()?;

    let drain_deadline = Instant::now() + Duration::from_secs(options.drain_timeout_secs);
    let post_queue = loop {
        let q: Value = client
            .get(format!("{base}/api/v1/queue"))
            .bearer_auth(&api_token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if q["pending_events"].as_u64() == Some(0) {
            break q;
        }
        ensure!(Instant::now() < drain_deadline, "error drain timed out");
        sleep(Duration::from_millis(25)).await;
    };

    let run_until_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64 + 60_000;
    let endpoints_resp: Value = client
        .get(format!(
            "{base}/api/v1/apm/endpoints?project_id={project_id}&since_ms={run_since_ms}&until_ms={run_until_ms}&limit=100"
        ))
        .bearer_auth(&api_token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let releases_resp: Value = client
        .get(format!(
            "{base}/api/v1/releases?project_id={project_id}&since_ms={run_since_ms}&until_ms={run_until_ms}&limit=50"
        ))
        .bearer_auth(&api_token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let monitors_resp: Value = client
        .get(format!(
            "{base}/api/v1/monitors?project_id={project_id}&limit=50"
        ))
        .bearer_auth(&api_token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    let st = stats.lock().unwrap();
    let ack_total = st.ack_tx + st.ack_err;
    let reconciled_tx = endpoints_resp["total_count"].as_u64().unwrap_or(0) as usize;
    let post_indexed = post_queue["indexed_events"].as_u64().unwrap_or(0);
    let indexed_err_delta = (post_indexed - pre_indexed) as usize;

    let report = json!({
        "schema_version": 1,
        "status": "complete",
        "started_at": chrono::Utc::now().to_rfc3339(),
        "settings": {
            "rate": options.rate,
            "seconds": options.seconds,
            "concurrency": options.concurrency,
            "error_every": options.error_every,
            "tls_custom_ca": options.ca_cert.is_some(),
            "monthly_equivalent_requests": (options.rate as f64) * 30.0 * 86_400.0,
            "baseline_1x_ratio": ((options.rate as f64) * 30.0 * 86_400.0) / 130_000_000.0,
        },
        "measurements": {
            "scheduled": total_requests,
            "acknowledged_total": ack_total,
            "acknowledged_transactions": st.ack_tx,
            "acknowledged_errors": st.ack_err,
            "http_429": st.http_429,
            "http_503": st.http_503,
            "other_rejected": st.other_rejected,
            "ambiguous": st.ambiguous,
            "client_misses": st.missed,
            "elapsed_seconds": (elapsed_secs * 1000.0).round() / 1000.0,
            "achieved_rps": ((ack_total as f64 / elapsed_secs) * 100.0).round() / 100.0,
            "wire_mib": ((st.wire_bytes as f64 / (1024.0 * 1024.0)) * 100.0).round() / 100.0,
            "decoded_mib": ((st.decoded_bytes as f64 / (1024.0 * 1024.0)) * 100.0).round() / 100.0,
            "ack_latency_ms": st.ack_latencies.report(),
            "outcomes": st.outcomes,
        },
        "dashboard_reads_during_load": {
            "latency_ms": read_latencies.lock().unwrap().report(),
            "errors": reader_errors.load(Ordering::Relaxed),
        },
        "reconciliation": {
            "reconciled_transactions": reconciled_tx,
            "tx_match": reconciled_tx >= st.ack_tx && (st.http_429 > 0 || reconciled_tx == st.ack_tx),
            "indexed_error_delta": indexed_err_delta,
            "error_match": indexed_err_delta == st.ack_err,
            "endpoint_rows": endpoints_resp["items"].as_array().map_or(0, |a| a.len()),
            "release_rows": releases_resp["items"].as_array().map_or(0, |a| a.len()),
            "monitor_rows": monitors_resp["items"].as_array().map_or(0, |a| a.len()),
        }
    });

    let out_path = options
        .report
        .clone()
        .unwrap_or_else(|| root.join("target/apm-bench.json"));
    if let Some(parent) = out_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&out_path, serde_json::to_string_pretty(&report)? + "\n")?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    println!("Report: {}", out_path.display());

    ensure!(
        indexed_err_delta == st.ack_err,
        "error reconciliation mismatch: indexed {indexed_err_delta} != ack {}",
        st.ack_err
    );
    if st.http_429 == 0 {
        ensure!(
            reconciled_tx == st.ack_tx,
            "transaction reconciliation mismatch: reconciled {reconciled_tx} != ack {}",
            st.ack_tx
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fullstack_template_pool_decodes_cleanly_in_oxi_ingest() {
        let pool = build_fullstack_template_pool(
            1_764_974_880.0,
            "http://11111111111111111111111111111111@localhost:8080/1",
        )
        .unwrap();
        assert_eq!(pool.len(), 100);
        let mut gzipped = 0usize;
        let mut tunnels = 0usize;
        let mut otlp = 0usize;
        for tpl in &pool {
            match tpl.route {
                TargetRoute::OtlpProto => {
                    otlp += 1;
                    let dec = oxi_ingest::otlp::decode_otlp_traces(
                        &tpl.body.0,
                        "",
                        "application/x-protobuf",
                    )
                    .unwrap();
                    assert_eq!(dec.transactions.len(), 1);
                }
                TargetRoute::Envelope | TargetRoute::Tunnel => {
                    if tpl.route == TargetRoute::Tunnel {
                        tunnels += 1;
                    }
                    let enc = if tpl.gzip {
                        gzipped += 1;
                        "gzip"
                    } else {
                        ""
                    };
                    let decoded = oxi_ingest::decode(&tpl.body.0, enc).unwrap();
                    assert_eq!(decoded.transactions.len(), 1);
                }
            }
        }
        assert_eq!(gzipped, 10);
        assert_eq!(tunnels, 10);
        assert_eq!(otlp, 10);
    }

    #[test]
    fn validates_apm_bench_options() {
        let valid = Options {
            base_url: "http://127.0.0.1:8080".into(),
            config: None,
            dsn: None,
            read_token: None,
            rate: 50,
            seconds: 10,
            concurrency: 64,
            error_every: 500,
            timeout_secs: 10,
            drain_timeout_secs: 60,
            ca_cert: None,
            report: None,
        };
        assert!(valid.validate().is_ok());
        let bad = Options {
            rate: 0,
            ..valid.clone()
        };
        assert!(bad.validate().is_err());

        let bad_ca = Options {
            ca_cert: Some(PathBuf::from("/tmp/ca.crt")),
            ..valid.clone()
        };
        assert!(bad_ca.validate().is_err());

        let good_ca = Options {
            base_url: "https://example.invalid".into(),
            ca_cert: Some(PathBuf::from("/tmp/ca.crt")),
            ..valid
        };
        assert!(good_ca.validate().is_ok());
    }
}
