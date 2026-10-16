//! Closed-loop, local release-server measurements. This is not a capacity guarantee.
use anyhow::{Context, Result, ensure};
use clap::Args;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    process::Command,
    task::JoinSet,
    time::{sleep, timeout},
};

#[derive(Args)]
pub struct Options {
    /// Requests per phase (two phases, no automatic retries).
    #[arg(long, default_value_t = 10000)]
    pub requests: usize,
    #[arg(long, default_value_t = 8)]
    pub concurrency: usize,
    /// Higher-concurrency stress phase; rejection is measured, not guaranteed.
    #[arg(long, default_value_t = 64)]
    pub overload_concurrency: usize,
    /// Extra ASCII padding in each event, excluding envelope and JSON overhead.
    #[arg(long, default_value_t = 1024)]
    pub payload_bytes: usize,
    #[arg(long, default_value_t = 10)]
    pub timeout_secs: u64,
    #[arg(long)]
    pub report: Option<PathBuf>,
    /// Benchmark an existing server executable without rebuilding; record its hash, not its path.
    #[arg(long)]
    pub server_binary: Option<PathBuf>,
}
impl Options {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=100_000).contains(&self.requests),
            "requests must be 1..=100000"
        );
        ensure!(
            (1..=512).contains(&self.concurrency) && (1..=512).contains(&self.overload_concurrency),
            "concurrency must be 1..=512"
        );
        ensure!(
            self.payload_bytes <= 65_536,
            "payload-bytes must be <=65536"
        );
        ensure!(
            (1..=60).contains(&self.timeout_secs),
            "timeout-secs must be 1..=60"
        );
        Ok(())
    }
}

pub async fn run(root: &Path, options: Options) -> Result<()> {
    options.validate()?;
    let path = options
        .report
        .clone()
        .unwrap_or_else(|| root.join("target/benchmark.json"));
    let mut report = json!({"schema_version":1,"status":"running","started_at":chrono::Utc::now().to_rfc3339(),
        "platform":{"os":std::env::consts::OS,"arch":std::env::consts::ARCH,"logical_cpus":std::thread::available_parallelism().ok().map(|n|n.get())},
        "methodology":{"profile":"release","load_model":"closed_loop","elapsed":"start before spawning workers to last worker completion; excludes result collection and final resource sampling","transport":"HTTP loopback, uncompressed envelopes, keepalive, no retries","storage":"temporary local directory, SQLite WAL FULL","rss":"server process only; ps samples every approximately 100ms; null when unavailable; sampled peak is not a true peak","cpu":"server cumulative CPU delta from ps divided by worker completion wall time; 100% equals one CPU core; null when unavailable or phase duration is less than five CPU timer ticks; ps sampling brackets rather than exactly matches the phase","limitations":["client and server share host resources","closed-loop latency excludes queueing before a worker sends","two phases share a database; stress runs second","no warmup; first requests include cold-cache effects","no performance pass/fail thresholds; compare only equivalent hosts and filesystems"]},
        "settings":{"requests_per_phase":options.requests,"concurrency":options.concurrency,"overload_concurrency":options.overload_concurrency,"padding_bytes":options.payload_bytes,"request_timeout_seconds":options.timeout_secs},"phases":[]});
    let result = exercise(root, &options, &mut report).await;
    report["status"] = json!(if result.is_ok() { "complete" } else { "fail" });
    if result.is_err() {
        report["error"] = json!("benchmark_failed");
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
async fn exercise(root: &Path, options: &Options, report: &mut Value) -> Result<()> {
    let binary = if let Some(path) = &options.server_binary {
        // The supplied executable's build flags cannot be inferred from its name.
        report["methodology"]["profile"] = json!("supplied_binary_unknown");
        std::fs::canonicalize(path).context("resolve supplied server binary")?
    } else {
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
        root.join("target/release")
            .join(format!("oxiscope{}", std::env::consts::EXE_SUFFIX))
    };
    report["server_binary"] = binary_metadata(&binary)?;
    let tmp = tempfile::Builder::new()
        .prefix("oxiscope-bench-")
        .tempdir()?;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port().to_string();
    drop(listener);
    let base = format!("http://127.0.0.1:{port}");
    let make_command = |task: &str| {
        let mut cmd = command(&binary, root);
        cmd.arg("--data-dir").arg(tmp.path()).args([
            "--host",
            "127.0.0.1",
            "--port",
            &port,
            "--base-url",
            &base,
            task,
        ]);
        cmd
    };
    let cfg = timeout(Duration::from_secs(10), make_command("config").output()).await??;
    ensure!(cfg.status.success(), "configuration failed");
    let cfg: Value = serde_json::from_slice(&cfg.stdout)?;
    let dsn = cfg["dsn"].as_str().context("missing DSN")?.to_owned();
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(options.timeout_secs))
        .build()?;
    let mut server = make_command("serve")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let pid = server.id().context("missing server PID")?;
    let result = async {
        timeout(Duration::from_secs(10), async {
            loop {
                ensure!(server.try_wait()?.is_none(), "server exited during startup");
                if let Ok(response) = client.get(format!("{base}/health/ready")).send().await
                    && response.status().is_success()
                {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("startup timeout")??;
        sleep(Duration::from_millis(250)).await;
        report["idle_rss_bytes"] = json!(sample(pid).await.map(|s| s.rss));
        for (index, (name, concurrency)) in [
            ("baseline", options.concurrency),
            ("stress", options.overload_concurrency),
        ]
        .into_iter()
        .enumerate()
        {
            let context = Phase {
                client: client.clone(),
                url: format!("{base}/api/1/envelope/"),
                dsn: dsn.clone(),
                pid,
                data: tmp.path().to_owned(),
            };
            let phase = context.run(options, concurrency, index).await?;
            eprintln!(
                "{name}: {} acknowledged, {} errors",
                phase["acknowledged"], phase["errors"]
            );
            report["phases"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":name,"measurements":phase}));
        }
        ensure!(
            client
                .get(format!("{base}/health/ready"))
                .send()
                .await?
                .status()
                .is_success(),
            "server not ready after stress"
        );
        report["ready_after_stress"] = json!(true);
        Ok(())
    }
    .await;
    server.kill().await?;
    result
}

fn binary_metadata(path: &Path) -> Result<Value> {
    ensure!(path.is_file(), "server binary must be a regular file");
    let bytes = std::fs::read(path).context("read server binary")?;
    Ok(json!({"sha256":format!("{:x}", Sha256::digest(&bytes)),"bytes":bytes.len()}))
}

struct Phase {
    client: reqwest::Client,
    url: String,
    dsn: String,
    pid: u32,
    data: PathBuf,
}
impl Phase {
    async fn run(&self, options: &Options, concurrency: usize, phase: usize) -> Result<Value> {
        let before_bytes = storage_bytes(&self.data)?;
        let before = sample(self.pid).await;
        let mut peak = before.as_ref().map(|s| s.rss);
        let mut tasks = JoinSet::new();
        let started = Instant::now();
        for worker in 0..concurrency.min(options.requests) {
            let client = self.client.clone();
            let url = self.url.clone();
            let dsn = self.dsn.clone();
            let requests = options.requests;
            let padding = "x".repeat(options.payload_bytes);
            tasks.spawn(async move {
                let mut results = Vec::new();
                for index in (worker..requests).step_by(concurrency) {
                    let id = format!("{:032x}", phase * requests + index + 1);
                    let body = envelope(&dsn, &id, &padding);
                    let bytes = body.len();
                    let begin = Instant::now();
                    let (status, ack) = match client
                        .post(&url)
                        .header("content-type", "application/x-sentry-envelope")
                        .body(body)
                        .send()
                        .await
                    {
                        Ok(response) => {
                            let status = response.status();
                            match response.json::<Value>().await {
                                Ok(body) => (
                                    status.as_u16().to_string(),
                                    status.is_success()
                                        && body["accepted"] == 1
                                        && body["id"] == id,
                                ),
                                Err(_) => (format!("{}_invalid_response", status.as_u16()), false),
                            }
                        }
                        Err(error) => (
                            if error.is_timeout() {
                                "timeout"
                            } else {
                                "transport_error"
                            }
                            .to_owned(),
                            false,
                        ),
                    };
                    results.push((begin.elapsed().as_secs_f64() * 1000.0, status, ack, bytes));
                }
                (results, Instant::now())
            });
        }
        let mut samples = Vec::new();
        let mut completed = started;
        let mut ticker = tokio::time::interval(Duration::from_millis(100));
        while !tasks.is_empty() {
            tokio::select! {
                result = tasks.join_next() => { if let Some(result) = result { let (results, finished) = result?; samples.extend(results); completed = completed.max(finished); } },
                _ = ticker.tick() => { if let Some(s) = sample(self.pid).await { peak = Some(peak.unwrap_or(0).max(s.rss)); } }
            }
        }
        let elapsed = completed.duration_since(started).as_secs_f64();
        let after = sample(self.pid).await;
        if let Some(s) = &after {
            peak = Some(peak.unwrap_or(0).max(s.rss));
        }
        let (cpu, cpu_resolution, cpu_quantization_warning) =
            cpu_measurement(before.as_ref(), after.as_ref(), elapsed);
        let mut statuses = BTreeMap::<String, usize>::new();
        let mut all = Vec::new();
        let mut accepted = Vec::new();
        let mut sent_bytes = 0usize;
        for (latency, status, ack, bytes) in samples {
            *statuses.entry(status).or_default() += 1;
            all.push(latency);
            if ack {
                accepted.push(latency);
            }
            sent_bytes += bytes;
        }
        ensure!(all.len() == options.requests, "incomplete benchmark");
        let after_bytes = storage_bytes(&self.data)?;
        Ok(
            json!({"short_phase_warning":elapsed<1.0,"requests":all.len(),"concurrency":concurrency.min(options.requests),"acknowledged":accepted.len(),"errors":all.len()-accepted.len(),"outcomes":statuses,"elapsed_seconds":elapsed,
            "completed_requests_per_second":all.len() as f64 / elapsed,"acknowledged_events_per_second":accepted.len() as f64 / elapsed,
            "latency_ms_all":percentiles(&mut all),"latency_ms_acknowledged":percentiles(&mut accepted),
            "request_body_bytes":sent_bytes,"sampled_peak_rss_bytes":peak,"server_cpu_seconds":cpu,"cpu_timer_resolution_seconds":cpu_resolution,"cpu_quantization_warning":cpu_quantization_warning,"server_cpu_percent_one_core":cpu.map(|s|s/elapsed*100.0),
            "storage_bytes_before":before_bytes,"storage_bytes_after":after_bytes,"storage_growth_bytes":after_bytes as i64-before_bytes as i64}),
        )
    }
}
fn envelope(dsn: &str, id: &str, padding: &str) -> String {
    let event = json!({"event_id":id,"platform":"other","level":"error","message":"benchmark event","extra":{"padding":padding}}).to_string();
    format!(
        "{}\n{}\n{}\n",
        json!({"dsn":dsn,"event_id":id}),
        json!({"type":"event","length":event.len()}),
        event
    )
}
fn percentiles(values: &mut [f64]) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_by(f64::total_cmp);
    let at = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    json!({"p50":at(50),"p95":at(95),"p99":at(99),"max":values[values.len()-1],"method":"nearest_rank"})
}
fn storage_bytes(path: &Path) -> Result<u64> {
    let mut total = 0;
    for name in [
        "oxiscope.sqlite",
        "oxiscope.sqlite-wal",
        "oxiscope.sqlite-shm",
    ] {
        match std::fs::metadata(path.join(name)) {
            Ok(metadata) => total += metadata.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(total)
}
struct Sample {
    rss: u64,
    cpu_seconds: f64,
    cpu_resolution_seconds: f64,
}
fn cpu_measurement(
    before: Option<&Sample>,
    after: Option<&Sample>,
    elapsed: f64,
) -> (Option<f64>, Option<f64>, bool) {
    let Some((before, after)) = before.zip(after) else {
        return (None, None, false);
    };
    let resolution = before
        .cpu_resolution_seconds
        .max(after.cpu_resolution_seconds);
    let too_short = elapsed < 5.0 * resolution;
    let delta = (after.cpu_seconds - before.cpu_seconds).max(0.0);
    (
        if too_short { None } else { Some(delta) },
        Some(resolution),
        too_short,
    )
}
async fn sample(pid: u32) -> Option<Sample> {
    if !cfg!(unix) {
        return None;
    }
    let output = timeout(
        Duration::from_secs(1),
        Command::new("ps")
            .kill_on_drop(true)
            .args(["-p", &pid.to_string(), "-o", "rss=", "-o", "time="])
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    parse_sample(std::str::from_utf8(&output.stdout).ok()?)
}
fn parse_sample(text: &str) -> Option<Sample> {
    let mut fields = text.split_whitespace();
    let rss = fields.next()?.parse::<u64>().ok()?.checked_mul(1024)?;
    let time = fields.next()?;
    let (days, time) = match time.split_once('-') {
        Some((days, time)) => (days.parse::<f64>().ok()?, time),
        None => (0.0, time),
    };
    let mut seconds = 0.0;
    for field in time.split(':') {
        seconds = seconds * 60.0 + field.parse::<f64>().ok()?;
    }
    Some(Sample {
        rss,
        cpu_seconds: days * 86400.0 + seconds,
        cpu_resolution_seconds: time
            .rsplit_once('.')
            .map_or(1.0, |(_, fraction)| 10_f64.powi(-(fraction.len() as i32))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percentiles_cover_empty_single_and_nearest_rank() {
        assert_eq!(percentiles(&mut []), Value::Null);
        assert_eq!(percentiles(&mut [7.0])["p99"], 7.0);
        let mut values: Vec<f64> = (1..=100).rev().map(f64::from).collect();
        let result = percentiles(&mut values);
        assert_eq!(result["p50"], 50.0);
        assert_eq!(result["p95"], 95.0);
        assert_eq!(result["p99"], 99.0);
    }
    #[test]
    fn resource_samples_support_linux_and_macos_cpu_formats() {
        let sample = parse_sample(" 1234 1:02.50\n").unwrap();
        assert_eq!(sample.rss, 1234 * 1024);
        assert_eq!(sample.cpu_seconds, 62.5);
        assert_eq!(parse_sample("1 1-02:03:04").unwrap().cpu_seconds, 93784.0);
        assert!(parse_sample("").is_none());
        assert!(parse_sample("bad 00:00").is_none());
    }
    #[test]
    fn cpu_estimates_respect_reported_timer_resolution() {
        let linux_before = parse_sample("1024 00:00:00").unwrap();
        let linux_after = parse_sample("1024 00:00:00").unwrap();
        assert_eq!(
            cpu_measurement(Some(&linux_before), Some(&linux_after), 0.8),
            (None, Some(1.0), true)
        );
        assert_eq!(
            cpu_measurement(Some(&linux_before), Some(&linux_after), 5.0),
            (Some(0.0), Some(1.0), false)
        );
        let mac_before = parse_sample("1024 0:00.00").unwrap();
        let mac_after = parse_sample("1024 0:00.25").unwrap();
        assert_eq!(
            cpu_measurement(Some(&mac_before), Some(&mac_after), 0.8),
            (Some(0.25), Some(0.01), false)
        );
        assert_eq!(
            cpu_measurement(None, Some(&mac_after), 0.8),
            (None, None, false)
        );
    }
    #[test]
    fn payload_lengths_and_storage_accounting() {
        let body = envelope(
            "http://key@localhost/1",
            "00000000000000000000000000000001",
            "é",
        );
        let lines: Vec<_> = body.lines().collect();
        let header: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(header["length"], lines[2].len());
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("oxiscope.sqlite"), b"123").unwrap();
        std::fs::write(tmp.path().join("oxiscope.sqlite-wal"), b"4567").unwrap();
        std::fs::write(tmp.path().join("unrelated"), b"ignore").unwrap();
        assert_eq!(storage_bytes(tmp.path()).unwrap(), 7);
    }
    #[test]
    fn binary_provenance_is_content_addressed_without_paths() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        std::fs::write(&first, b"abc").unwrap();
        std::fs::write(&second, b"abc").unwrap();
        let metadata = binary_metadata(&first).unwrap();
        assert_eq!(metadata, binary_metadata(&second).unwrap());
        assert_eq!(
            metadata,
            json!({"bytes":3,"sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"})
        );
        std::fs::write(&second, b"changed").unwrap();
        assert_ne!(metadata, binary_metadata(&second).unwrap());
        assert!(binary_metadata(dir.path()).is_err());
        assert!(binary_metadata(&dir.path().join("missing")).is_err());
    }

    #[test]
    fn reject_unbounded_workloads() {
        let mut options = Options {
            requests: 1,
            concurrency: 1,
            overload_concurrency: 64,
            payload_bytes: 1024,
            timeout_secs: 10,
            report: None,
            server_binary: None,
        };
        assert!(options.validate().is_ok());
        options.requests = 0;
        assert!(options.validate().is_err());
        options.requests = 1;
        options.concurrency = 513;
        assert!(options.validate().is_err());
    }
}
