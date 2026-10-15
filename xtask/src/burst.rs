//! Open-loop burst injection with durable-acknowledgement crash verification.
use anyhow::{Context, Result, ensure};
use clap::Args;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::Semaphore,
    task::JoinSet,
    time::{Instant, sleep, sleep_until, timeout},
};

#[derive(Args)]
pub struct Options {
    #[arg(long, default_value_t = 1000)]
    pub events: usize,
    /// Scheduled requests per second; missed slots are counted, never queued at the client.
    #[arg(long, default_value_t = 2000)]
    pub rate: usize,
    #[arg(long, default_value_t = 128)]
    pub concurrency: usize,
    #[arg(long, default_value_t = 1024)]
    pub payload_bytes: usize,
    /// Compress HTTP envelope bodies (queue accounting remains decoded bytes).
    #[arg(long)]
    pub gzip: bool,
    /// Delay indexing long enough to leave a durable backlog before force termination.
    #[arg(long, default_value_t = 60000)]
    pub index_delay_ms: u64,
    #[arg(long, default_value_t = 10)]
    pub timeout_secs: u64,
    #[arg(long, default_value_t = 120)]
    pub drain_timeout_secs: u64,
    #[arg(long)]
    pub report: Option<PathBuf>,
}
impl Options {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=100_000).contains(&self.events),
            "events must be 1..=100000"
        );
        ensure!(
            (1..=100_000).contains(&self.rate),
            "rate must be 1..=100000"
        );
        ensure!(
            (1..=512).contains(&self.concurrency),
            "concurrency must be 1..=512"
        );
        ensure!(self.payload_bytes <= 65536, "payload-bytes must be <=65536");
        ensure!(
            (1..=60).contains(&self.timeout_secs),
            "timeout-secs must be 1..=60"
        );
        ensure!(
            (1..=600).contains(&self.drain_timeout_secs),
            "drain-timeout-secs must be 1..=600"
        );
        ensure!(
            (1..=60_000).contains(&self.index_delay_ms),
            "index-delay-ms must be 1..=60000"
        );
        Ok(())
    }
}
pub async fn run(root: &Path, options: Options) -> Result<()> {
    options.validate()?;
    let path = options
        .report
        .clone()
        .unwrap_or_else(|| root.join("target/burst.json"));
    let mut report = json!({"schema_version":1,"status":"running","started_at":chrono::Utc::now().to_rfc3339(),
        "methodology":{"client_profile":if cfg!(debug_assertions) {"debug"} else {"release"},"server_profile":"release","payload":"repeated ASCII padding; highly compressible with gzip","load_model":"open_loop","schedule_miss":"no free concurrency slot or scheduler more than 10ms late; never deferred","transport":"HTTP loopback, keepalive, no automatic retries","acknowledgement":"HTTP200 with accepted=1, matching ID, queued=true and durability=sqlite_wal_full","ambiguous":"transport failure, timeout, uncertain server error, or malformed success may already be durable; must retry same ID","durability_test":"force termination after responses, restart same directory, verify every acknowledged ID","limitations":["client and server share host resources","process crash is not power-loss testing","bounded disk and admission necessarily reject overload; this is not a zero-loss network guarantee"]},
        "settings":{"events":options.events,"rate":options.rate,"concurrency":options.concurrency,"payload_bytes":options.payload_bytes,"gzip":options.gzip,"index_delay_ms":options.index_delay_ms}});
    let result = exercise(root, &options, &mut report).await;
    report["status"] = json!(if result.is_ok() { "pass" } else { "fail" });
    if result.is_err() {
        report["error"] = json!("burst_validation_failed");
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&path, serde_json::to_string_pretty(&report)? + "\n")?;
    println!("Report: {}", path.display());
    result
}

fn command(binary: impl AsRef<std::ffi::OsStr>, root: &Path) -> Command {
    let mut cmd = Command::new(binary);
    cmd.current_dir(root).kill_on_drop(true);
    cmd
}
struct Local {
    root: PathBuf,
    binary: PathBuf,
    data: tempfile::TempDir,
    port: String,
    base: String,
    dsn: String,
    token: String,
    client: reqwest::Client,
}
impl Local {
    async fn new(root: &Path, options: &Options) -> Result<Self> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port().to_string();
        drop(listener);
        let mut local = Self {
            root: root.to_owned(),
            binary: root
                .join("target/release")
                .join(format!("oxiscope{}", std::env::consts::EXE_SUFFIX)),
            data: tempfile::Builder::new()
                .prefix("oxiscope-burst-")
                .tempdir()?,
            base: format!("http://127.0.0.1:{port}"),
            port,
            dsn: String::new(),
            token: String::new(),
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(options.timeout_secs))
                .build()?,
        };
        let output = timeout(Duration::from_secs(10), local.cmd("config").output()).await??;
        ensure!(output.status.success(), "configuration failed");
        let config: Value = serde_json::from_slice(&output.stdout)?;
        local.dsn = config["dsn"].as_str().context("missing DSN")?.to_owned();
        local.token = config["api_token"]
            .as_str()
            .context("missing API token")?
            .to_owned();
        Ok(local)
    }
    fn cmd(&self, task: &str) -> Command {
        let mut cmd = command(&self.binary, &self.root);
        cmd.arg("--data-dir").arg(self.data.path()).args([
            "--host",
            "127.0.0.1",
            "--port",
            &self.port,
            "--base-url",
            &self.base,
            task,
        ]);
        cmd
    }
    async fn start(&self, delay: u64, capacity: u64) -> Result<Child> {
        let mut child = self
            .cmd("serve")
            .args([
                "--index-delay-ms",
                &delay.to_string(),
                "--queue-max-bytes",
                &capacity.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        timeout(Duration::from_secs(10), async {
            loop {
                ensure!(child.try_wait()?.is_none(), "server exited during startup");
                if let Ok(response) = self
                    .client
                    .get(format!("{}/health/ready", self.base))
                    .send()
                    .await
                    && response.status().is_success()
                {
                    break;
                }
                sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("server startup timeout")??;
        Ok(child)
    }
    async fn get(&self, path: &str) -> Result<Value> {
        Ok(self
            .client
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
    async fn drain(&self, seconds: u64) -> Result<Value> {
        timeout(Duration::from_secs(seconds), async {
            loop {
                let queue = self.get("/api/v1/queue").await?;
                if queue["pending_events"] == 0 {
                    return Ok::<_, anyhow::Error>(queue);
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .context("queue drain timed out")?
    }
    async fn burst(&self, options: &Options) -> Result<(Value, Vec<String>)> {
        let mut tasks = JoinSet::new();
        let slots = Arc::new(Semaphore::new(options.concurrency));
        let mut results = Results::default();
        let began = Instant::now();
        for index in 0..options.events {
            let due = began + Duration::from_secs_f64(index as f64 / options.rate as f64);
            sleep_until(due).await;
            while let Some(result) = tasks.try_join_next() {
                results.record(result?);
            }
            let permit = slots.clone().try_acquire_owned();
            if Instant::now().saturating_duration_since(due) > Duration::from_millis(10)
                || permit.is_err()
            {
                results.missed += 1;
                continue;
            }
            let permit = permit.unwrap();
            let client = self.client.clone();
            let url = format!("{}/api/1/envelope/", self.base);
            let id = format!("{:032x}", index + 1);
            let body = envelope(&self.dsn, &id, options.payload_bytes);
            let gzip = options.gzip;
            tasks.spawn(async move {
                let _permit = permit;
                let started = Instant::now();
                let outcome = send(&client, &url, &id, body, gzip).await;
                (
                    id,
                    outcome,
                    started.elapsed().as_secs_f64() * 1000.0,
                    started.saturating_duration_since(due).as_secs_f64() * 1000.0,
                )
            });
        }
        while let Some(result) = tasks.join_next().await {
            results.record(result?);
        }
        Ok(results.finish(options.events, began.elapsed()))
    }
}
#[derive(Debug, PartialEq)]
pub(super) enum Outcome {
    Ack,
    Rejected(u16),
    Ambiguous(&'static str),
}
fn request(
    client: &reqwest::Client,
    url: &str,
    body: String,
    gzip: bool,
) -> Result<reqwest::RequestBuilder> {
    use std::io::Write;
    let request = client
        .post(url)
        .header("content-type", "application/x-sentry-envelope");
    if gzip {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(body.as_bytes())?;
        Ok(request
            .header("content-encoding", "gzip")
            .body(encoder.finish()?))
    } else {
        Ok(request.body(body))
    }
}
fn durable_receipt(body: &Value, id: &str, duplicate: bool) -> bool {
    body["id"] == id
        && body["accepted"] == usize::from(!duplicate)
        && (!duplicate || body["duplicates"] == 1)
        && body["queued"] == true
        && body["durability"] == "sqlite_wal_full"
}
pub(super) async fn send(
    client: &reqwest::Client,
    url: &str,
    id: &str,
    body: String,
    gzip: bool,
) -> Outcome {
    let request = match request(client, url, body, gzip) {
        Ok(request) => request,
        Err(_) => return Outcome::Ambiguous("client_encoding_error"),
    };

    match request.send().await {
        Ok(response) => {
            let status = response.status().as_u16();
            // A timeout or server failure may happen after durable admission.
            if status == 408 {
                return Outcome::Ambiguous("http_408");
            }
            if (500..600).contains(&status) {
                let body = response.json::<Value>().await.ok();
                let rejected_before_admission = status == 503
                    && body.as_ref().is_some_and(|body| {
                        body["code"] == "unavailable"
                            && matches!(
                                body["error"].as_str(),
                                Some("server busy" | "ingest queue capacity exhausted")
                            )
                    });
                return if rejected_before_admission {
                    Outcome::Rejected(status)
                } else {
                    Outcome::Ambiguous("http_server_error")
                };
            }
            if !(200..300).contains(&status) {
                return Outcome::Rejected(status);
            }
            match response.json::<Value>().await {
                Ok(body) if status == 200 && durable_receipt(&body, id, false) => Outcome::Ack,
                _ => Outcome::Ambiguous("invalid_success_response"),
            }
        }
        Err(error) => Outcome::Ambiguous(if error.is_timeout() {
            "timeout"
        } else {
            "transport_error"
        }),
    }
}
#[derive(Default)]
struct Results {
    ids: Vec<String>,
    missed: usize,
    rejected: usize,
    ambiguous: usize,
    outcomes: BTreeMap<String, usize>,
    latencies: Vec<f64>,
    schedule_lags: Vec<f64>,
}
impl Results {
    fn record(&mut self, (id, outcome, latency, lag): (String, Outcome, f64, f64)) {
        let key = match outcome {
            Outcome::Ack => {
                self.ids.push(id);
                "200_acknowledged".to_owned()
            }
            Outcome::Rejected(status) => {
                self.rejected += 1;
                status.to_string()
            }
            Outcome::Ambiguous(reason) => {
                self.ambiguous += 1;
                reason.to_owned()
            }
        };
        *self.outcomes.entry(key).or_default() += 1;
        self.latencies.push(latency);
        self.schedule_lags.push(lag);
    }
    fn finish(mut self, scheduled: usize, elapsed: Duration) -> (Value, Vec<String>) {
        let report = json!({"scheduled":scheduled,"sent":self.latencies.len(),"acknowledged":self.ids.len(),"rejected":self.rejected,"ambiguous":self.ambiguous,"client_schedule_misses":self.missed,"outcomes":self.outcomes,"elapsed_seconds":elapsed.as_secs_f64(),"latency_ms":percentiles(&mut self.latencies),"schedule_lag_ms":percentiles(&mut self.schedule_lags)});
        (report, self.ids)
    }
}
fn percentiles(values: &mut [f64]) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_by(f64::total_cmp);
    json!({"p50":values[(values.len()*50).div_ceil(100)-1],"p95":values[(values.len()*95).div_ceil(100)-1],"p99":values[(values.len()*99).div_ceil(100)-1],"max":values[values.len()-1]})
}
fn envelope(dsn: &str, id: &str, padding: usize) -> String {
    let event = json!({"event_id":id,"platform":"other","level":"error","message":"burst durability test","extra":{"padding":"x".repeat(padding)}}).to_string();
    format!(
        "{}\n{}\n{}\n",
        json!({"dsn":dsn,"event_id":id}),
        json!({"type":"event","length":event.len()}),
        event
    )
}
async fn exercise(root: &Path, options: &Options, report: &mut Value) -> Result<()> {
    let status = timeout(
        Duration::from_secs(600),
        command("cargo", root)
            .env("CARGO_TARGET_DIR", root.join("target"))
            .args(["build", "--locked", "--release", "-p", "oxi-server"])
            .status(),
    )
    .await
    .context("release build timeout")??;
    ensure!(status.success(), "release build failed");
    let local = Local::new(root, options).await?;
    let capacity = (options.events as u64 * (options.payload_bytes as u64 + 4096)).max(1024 * 1024);
    let mut server = local.start(options.index_delay_ms, capacity).await?;
    let result = async {
        let (measurements,ids) = local.burst(options).await?;
        eprintln!("burst: {} acknowledged, {} rejected, {} ambiguous, {} client schedule misses", measurements["acknowledged"], measurements["rejected"], measurements["ambiguous"], measurements["client_schedule_misses"]);
        report["burst"] = measurements;
        ensure!(!ids.is_empty(),"no acknowledgements to verify");
        report["queue_before_crash"] = local.get("/api/v1/queue").await?;
        // Kill before assertions or event reads allow the slow indexer to drain.
        server.kill().await?;
        ensure!(report["queue_before_crash"]["pending_events"].as_u64().unwrap_or(0)>0,"no pending backlog at crash; increase index-delay-ms");
        server = local.start(10, capacity).await?;
        let drained = local.drain(options.drain_timeout_secs).await?;
        for id in &ids {
            ensure!(local.get(&format!("/api/v1/events/{id}")).await?["event_id"] == *id,"acknowledged event lost after crash");
        }
        report["recovery"] = json!({"acknowledged_ids_verified":ids.len(),"missing_acknowledged":0,"queue_after_drain":drained});
        eprintln!("recovery: verified {} acknowledged IDs; replaying duplicates", ids.len());
        // Replay precisely the acknowledged subset; transport failures remain explicitly ambiguous.
        for id in &ids {
            let response = request(&local.client,&format!("{}/api/1/envelope/",local.base),envelope(&local.dsn,id,options.payload_bytes),options.gzip)?.send().await?;
            ensure!(response.status().as_u16() == 200,"duplicate replay failed");
            let receipt = response.json::<Value>().await?;
            ensure!(durable_receipt(&receipt, id, true),"duplicate replay receipt mismatch");

        }
        let replayed = local.drain(options.drain_timeout_secs).await?;
        ensure!(replayed["indexed_events"] == drained["indexed_events"],"duplicate replay changed indexed count");
        report["replay"] = json!({"replayed":ids.len(),"indexed_count_unchanged":true,"queue":replayed});
        Ok::<_,anyhow::Error>(())
    }.await;
    if server.try_wait()?.is_none() {
        server.kill().await?;
    }
    result?;
    let tiny = Local::new(root, options).await?;
    let mut server = tiny.start(options.index_delay_ms, 1).await?;
    let result = async {
        let id = "ffffffffffffffffffffffffffffffff";
        let response = request(
            &tiny.client,
            &format!("{}/api/1/envelope/", tiny.base),
            envelope(&tiny.dsn, id, options.payload_bytes),
            options.gzip,
        )?
        .send()
        .await?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let queue = tiny.get("/api/v1/queue").await?;
        report["capacity_exhaustion"] =
            json!({"status":status,"retry_after":retry_after,"queue":queue});
        ensure!(
            status == 503,
            "queue exhaustion must reject explicitly with503"
        );
        ensure!(
            retry_after.is_some(),
            "queue exhaustion missing Retry-After"
        );
        ensure!(
            queue["pending_events"] == 0 && queue["indexed_events"] == 0,
            "rejected event unexpectedly stored"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    server.kill().await?;
    result
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn outcome_accounting_distinguishes_rejections_ambiguity_and_unsent_work() {
        let mut results = Results::default();
        results.record(("a".into(), Outcome::Ack, 1.0, 0.2));
        results.record(("b".into(), Outcome::Rejected(503), 2.0, 0.4));
        results.record(("c".into(), Outcome::Ambiguous("timeout"), 3.0, 0.1));
        results.missed = 2;
        let (report, ids) = results.finish(5, Duration::from_secs(1));
        assert_eq!(ids, vec!["a"]);
        assert_eq!(report["sent"], 3);
        assert_eq!(report["client_schedule_misses"], 2);
        assert_eq!(report["ambiguous"], 1);
        assert_eq!(report["outcomes"]["503"], 1);
        assert_eq!(report["latency_ms"]["p99"], 3.0);
    }
    #[tokio::test]
    async fn classify_real_http_responses_without_false_acknowledgements() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (status, body, expected) in [
            (
                200,
                r#"{"accepted":1,"id":"abc","queued":true,"durability":"sqlite_wal_full"}"#,
                Outcome::Ack,
            ),
            (
                200,
                r#"{"accepted":1,"id":"wrong"}"#,
                Outcome::Ambiguous("invalid_success_response"),
            ),
            (
                200,
                "broken",
                Outcome::Ambiguous("invalid_success_response"),
            ),
            (
                200,
                r#"{"accepted":1,"id":"abc"}"#,
                Outcome::Ambiguous("invalid_success_response"),
            ),
            (408, "timed out", Outcome::Ambiguous("http_408")),
            (
                500,
                "internal error",
                Outcome::Ambiguous("http_server_error"),
            ),
            (503, "overloaded", Outcome::Ambiguous("http_server_error")),
            (
                503,
                r#"{"code":"unavailable","error":"storage unavailable"}"#,
                Outcome::Ambiguous("http_server_error"),
            ),
            (
                503,
                r#"{"code":"wrong","error":"server busy"}"#,
                Outcome::Ambiguous("http_server_error"),
            ),
            (
                503,
                r#"{"code":"unavailable","error":"server busy"}"#,
                Outcome::Rejected(503),
            ),
            (
                503,
                r#"{"code":"unavailable","error":"ingest queue capacity exhausted"}"#,
                Outcome::Rejected(503),
            ),
            (400, "invalid request", Outcome::Rejected(400)),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let received = stream.read(&mut request).await.unwrap();
                assert!(received > 0);
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            });
            let client = reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap();
            assert_eq!(
                send(
                    &client,
                    &format!("http://{address}/"),
                    "abc",
                    "test".into(),
                    false
                )
                .await,
                expected
            );
            server.await.unwrap();
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        assert_eq!(
            send(
                &client,
                &format!("http://{address}/"),
                "abc",
                "test".into(),
                false
            )
            .await,
            Outcome::Ambiguous("transport_error")
        );
    }
    #[test]
    fn gzip_wire_body_round_trips_and_declares_content_encoding() {
        use std::io::Read;
        let client = reqwest::Client::new();
        let body = envelope(
            "http://key@localhost/1",
            "00000000000000000000000000000001",
            65536,
        );
        let encoded = request(&client, "http://localhost/", body.clone(), true)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(encoded.headers()["content-encoding"], "gzip");
        let bytes = encoded.body().unwrap().as_bytes().unwrap();
        assert!(bytes.len() < body.len());
        let mut decoded = String::new();
        flate2::read::GzDecoder::new(bytes)
            .read_to_string(&mut decoded)
            .unwrap();
        assert_eq!(decoded, body);
        let plain = request(&client, "http://localhost/", body.clone(), false)
            .unwrap()
            .build()
            .unwrap();
        assert!(plain.headers().get("content-encoding").is_none());
        assert_eq!(plain.body().unwrap().as_bytes().unwrap(), body.as_bytes());
    }
    #[test]
    fn duplicate_replay_requires_an_explicit_durable_duplicate_receipt() {
        let valid = json!({"id":"abc","accepted":0,"duplicates":1,"queued":true,"durability":"sqlite_wal_full"});
        assert!(durable_receipt(&valid, "abc", true));
        assert!(!durable_receipt(&valid, "other", true));
        for (key, value) in [
            ("accepted", json!(1)),
            ("duplicates", json!(0)),
            ("queued", json!(false)),
            ("durability", json!("memory")),
        ] {
            let mut invalid = valid.clone();
            invalid[key] = value;
            assert!(!durable_receipt(&invalid, "abc", true), "{key}");
        }
    }
    #[test]
    fn reject_unbounded_or_empty_bursts() {
        let mut options = Options {
            events: 1000,
            rate: 2000,
            concurrency: 128,
            payload_bytes: 1024,
            gzip: false,
            index_delay_ms: 60000,
            timeout_secs: 10,
            drain_timeout_secs: 120,
            report: None,
        };
        assert!(options.validate().is_ok());
        options.events = 100001;
        assert!(options.validate().is_err());
        options.events = 1;
        options.rate = 0;
        assert!(options.validate().is_err());
        options.rate = 1;
        options.concurrency = 513;
        assert!(options.validate().is_err());
    }
}
