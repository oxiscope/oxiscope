//! Bounded remote open-loop load with concurrent queue sampling.
use crate::burst::{Outcome, send};
use anyhow::{Context, Result, ensure};
use clap::{Args, ValueEnum};

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum PayloadPattern {
    Random,
    Repeat,
}
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};

#[derive(Args)]
pub struct Options {
    #[arg(long)]
    pub base_url: String,
    /// Additional trusted CA PEM bundle; HTTPS only, certificate and hostname checks remain enabled.
    #[arg(long)]
    pub ca_cert: Option<PathBuf>,
    /// Prefer OXISCOPE_CAPACITY_DSN to avoid command-line credential exposure.
    #[arg(long)]
    pub dsn: Option<String>,
    /// Read credentials from JSON emitted by oxiscope config.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Prefer OXISCOPE_CAPACITY_READ_TOKEN.
    #[arg(long)]
    pub read_token: Option<String>,
    #[arg(long, default_value_t = 1000)]
    pub rate: usize,
    #[arg(long, default_value_t = 60)]
    pub seconds: usize,
    /// Repeat RATE:SECONDS for a continuous profile (maximum eight phases).
    #[arg(long = "phase", conflicts_with_all = ["rate", "seconds"])]
    pub phases: Vec<Phase>,
    #[arg(long, default_value_t = 128)]
    pub concurrency: usize,
    #[arg(long, default_value_t = 1024)]
    pub payload_bytes: usize,
    #[arg(long, value_enum, default_value = "random")]
    pub payload_pattern: PayloadPattern,
    #[arg(long, default_value_t = 10)]
    pub timeout_secs: u64,
    #[arg(long, default_value_t = 120)]
    pub drain_timeout_secs: u64,
    #[arg(long)]
    pub report: Option<PathBuf>,
}

#[derive(Clone, Debug)]
pub struct Phase {
    rate: usize,
    seconds: usize,
}
impl std::str::FromStr for Phase {
    type Err = anyhow::Error;
    fn from_str(value: &str) -> Result<Self> {
        let (rate, seconds) = value
            .split_once(':')
            .context("phase must be RATE:SECONDS")?;
        let phase = Self {
            rate: rate.parse()?,
            seconds: seconds.parse()?,
        };
        phase.validate()?;
        Ok(phase)
    }
}
impl Phase {
    fn validate(&self) -> Result<()> {
        ensure!(
            (1..=100_000).contains(&self.rate),
            "phase rate must be 1..=100000"
        );
        ensure!(
            (1..=3600).contains(&self.seconds),
            "phase seconds must be 1..=3600"
        );
        Ok(())
    }
}

struct Schedule {
    phases: Vec<Phase>,
    events: usize,
    seconds: usize,
}
impl Schedule {
    fn due(&self, event: usize) -> (usize, Duration) {
        let mut first = 0;
        let mut start = 0;
        for (index, phase) in self.phases.iter().enumerate() {
            let end = first + phase.rate * phase.seconds;
            if event < end {
                return (
                    index,
                    Duration::from_secs(start)
                        + Duration::from_secs_f64((event - first) as f64 / phase.rate as f64),
                );
            }
            first = end;
            start += phase.seconds as u64;
        }
        unreachable!("event must be inside validated schedule")
    }
}
impl Options {
    fn validate(&self) -> Result<Schedule> {
        let phases = if self.phases.is_empty() {
            vec![Phase {
                rate: self.rate,
                seconds: self.seconds,
            }]
        } else {
            self.phases.clone()
        };
        ensure!(phases.len() <= 8, "at most eight phases per run");
        let mut events = 0usize;
        let mut seconds = 0usize;
        for phase in &phases {
            phase.validate()?;
            events = events
                .checked_add(
                    phase
                        .rate
                        .checked_mul(phase.seconds)
                        .context("schedule overflow")?,
                )
                .context("schedule overflow")?;
            seconds = seconds
                .checked_add(phase.seconds)
                .context("duration overflow")?;
        }
        ensure!(seconds <= 3600, "total duration must be <=3600 seconds");
        ensure!(
            (1..=1024).contains(&self.concurrency),
            "concurrency must be 1..=1024"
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
            events <= 10_000_000,
            "at most 10000000 scheduled events per run"
        );
        Ok(Schedule {
            phases,
            events,
            seconds,
        })
    }
}
// Fixed 0.1ms histogram: memory does not grow with the number of requests.
const HISTOGRAM_BINS: usize = 600_002;
struct Latencies {
    bins: Vec<u64>,
    count: u64,
    max: f64,
}
impl Default for Latencies {
    fn default() -> Self {
        Self {
            bins: vec![0; HISTOGRAM_BINS],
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
        let percentile = |p: u64| {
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
        json!({"p50":percentile(50),"p95":percentile(95),"p99":percentile(99),"max":self.max,"resolution_ms":0.1})
    }
}
#[derive(Default)]
struct Results {
    ack: usize,
    rejected: usize,
    ambiguous: usize,
    missed: usize,
    late_only: usize,
    slots_only: usize,
    late_and_slots: usize,
    outcomes: BTreeMap<String, usize>,
    all: Latencies,
    acknowledged: Latencies,
}
impl Results {
    fn record_miss(&mut self, late: bool, exhausted: bool) -> bool {
        match (late, exhausted) {
            (true, false) => self.late_only += 1,
            (false, true) => self.slots_only += 1,
            (true, true) => self.late_and_slots += 1,
            (false, false) => return false,
        }
        self.missed += 1;
        true
    }
    fn record(&mut self, outcome: &Outcome, ms: f64) {
        self.all.record(ms);
        let key = match outcome {
            Outcome::Ack => {
                self.ack += 1;
                self.acknowledged.record(ms);
                "200_acknowledged".to_owned()
            }
            Outcome::Rejected(s) => {
                self.rejected += 1;
                s.to_string()
            }
            Outcome::Ambiguous(s) => {
                self.ambiguous += 1;
                (*s).to_owned()
            }
        };
        *self.outcomes.entry(key).or_default() += 1;
    }
    fn report(&self, scheduled: usize, seconds: f64) -> Value {
        json!({"scheduled":scheduled,"sent":self.ack+self.rejected+self.ambiguous,"acknowledged":self.ack,"rejected":self.rejected,"ambiguous":self.ambiguous,"client_schedule_misses":self.missed,"client_schedule_miss_reasons":{"scheduler_late_only":self.late_only,"concurrency_exhausted_only":self.slots_only,"scheduler_late_and_concurrency_exhausted":self.late_and_slots},"outcomes":self.outcomes,"elapsed_seconds":seconds,"acknowledged_per_second":self.ack as f64/seconds,"all_response_latency_ms":self.all.report(),"acknowledged_latency_ms":self.acknowledged.report()})
    }
}

fn record_completion(
    aggregate: &mut Results,
    phases: &mut [Results],
    verification_ids: &mut Vec<String>,
    (outcome, ms, id, phase): (Outcome, f64, String, usize),
) {
    if outcome == Outcome::Ack && verification_ids.len() < 100 {
        verification_ids.push(id);
    }
    phases[phase].record(&outcome, ms);
    aggregate.record(&outcome, ms);
}
async fn queue(client: &reqwest::Client, base: &str, token: &str) -> Result<Value> {
    let value: Value = client
        .get(format!("{base}/api/v1/queue"))
        .bearer_auth(token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        value["pending_events"].as_u64().is_some() && value["pending_bytes"].as_u64().is_some(),
        "invalid queue response"
    );
    Ok(value)
}
fn credentials(option: Option<String>, variable: &str) -> Result<String> {
    option
        .or_else(|| std::env::var(variable).ok())
        .filter(|s| !s.is_empty())
        .with_context(|| format!("set {variable} or corresponding CLI option"))
}
fn capacity_envelope(dsn: &str, id: &str, bytes: usize, pattern: PayloadPattern) -> String {
    let digest = Sha256::digest(id.as_bytes());
    let mut state = u64::from_le_bytes(digest[..8].try_into().unwrap()).max(1);
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let padding: String = (0..bytes)
        .map(|_| match pattern {
            PayloadPattern::Repeat => 'x',
            PayloadPattern::Random => {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                alphabet[(state & 63) as usize] as char
            }
        })
        .collect();
    let event = json!({"event_id":id,"platform":"other","level":"error","message":"capacity test","extra":{"padding":padding}}).to_string();
    format!(
        "{}\n{}\n{}\n",
        json!({"dsn":dsn,"event_id":id}),
        json!({"type":"event","length":event.len()}),
        event
    )
}
fn capacity_client(options: &Options) -> Result<reqwest::Client> {
    let url = reqwest::Url::parse(&options.base_url).context("invalid base-url")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.path() == "/"
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "base-url must be HTTP(S) with root path, without credentials, query or fragment"
    );
    ensure!(
        options.ca_cert.is_none() || url.scheme() == "https",
        "--ca-cert requires an HTTPS base-url"
    );
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(options.timeout_secs));
    if let Some(path) = &options.ca_cert {
        let pem = std::fs::read(path).context("read CA certificate bundle")?;
        let certificates =
            reqwest::Certificate::from_pem_bundle(&pem).context("invalid CA certificate bundle")?;
        ensure!(
            !certificates.is_empty(),
            "CA bundle contains no certificates"
        );
        for certificate in certificates {
            builder = builder.add_root_certificate(certificate);
        }
    }
    builder.build().context("build capacity HTTP client")
}
pub async fn run(root: &Path, options: Options) -> Result<()> {
    let schedule = options.validate()?;
    let scheduled = schedule.events;
    let mut phase_results: Vec<Results> =
        schedule.phases.iter().map(|_| Results::default()).collect();
    let config: Value = match &options.config {
        Some(path) => serde_json::from_slice(&std::fs::read(path).context("read config file")?)
            .context("invalid config JSON")?,
        None => Value::Null,
    };
    let dsn = credentials(
        options
            .dsn
            .clone()
            .or_else(|| config["dsn"].as_str().map(str::to_owned)),
        "OXISCOPE_CAPACITY_DSN",
    )?;
    let token = credentials(
        options
            .read_token
            .clone()
            .or_else(|| config["api_token"].as_str().map(str::to_owned)),
        "OXISCOPE_CAPACITY_READ_TOKEN",
    )?;
    let client = capacity_client(&options)?;
    let base = options.base_url.trim_end_matches('/').to_owned();
    let initial = queue(&client, &base, &token)
        .await
        .context("queue preflight failed")?;
    let mut results = Results::default();
    let started_at = chrono::Utc::now();
    let began = Instant::now();
    let seed = format!(
        "{}:{}",
        std::process::id(),
        chrono::Utc::now()
            .timestamp_nanos_opt()
            .context("timestamp overflow")?
    );
    let run_id = format!("{:x}", Sha256::digest(seed.as_bytes()))[..16].to_owned();
    let (stop, mut stopped) = watch::channel(false);
    let monitor_client = client.clone();
    let monitor_base = base.clone();
    let monitor_token = token.clone();
    let sampler = tokio::spawn(async move {
        let mut samples = Vec::new();
        loop {
            tokio::select! { _ = stopped.changed() => break, _ = sleep(Duration::from_secs(1)) => {} }
            let started = began.elapsed().as_secs_f64();
            let sample = tokio::select! { _ = stopped.changed() => break, result = queue(&monitor_client, &monitor_base, &monitor_token) => result };
            samples.push(match sample {
                Ok(value) => json!({"seconds":started,"queue":value}),
                Err(_) => json!({"seconds":started,"error":"queue_sample_failed"}),
            });
        }
        samples
    });
    let slots = Arc::new(Semaphore::new(options.concurrency));
    let mut tasks = JoinSet::new();

    let mut verification_ids = Vec::new();
    for i in 0..scheduled {
        let (phase, offset) = schedule.due(i);
        let due = began + offset;
        sleep_until(due).await;
        while let Some(result) = tasks.try_join_next() {
            record_completion(
                &mut results,
                &mut phase_results,
                &mut verification_ids,
                result?,
            );
        }
        let permit = slots.clone().try_acquire_owned();
        let late = Instant::now().saturating_duration_since(due) > Duration::from_millis(10);
        let exhausted = permit.is_err();
        if results.record_miss(late, exhausted) {
            phase_results[phase].record_miss(late, exhausted);
            continue;
        }
        let permit = permit.unwrap();
        let client = client.clone();
        let endpoint = format!("{base}/api/1/envelope/");
        let id = format!("{run_id}{i:016x}");
        let body = capacity_envelope(&dsn, &id, options.payload_bytes, options.payload_pattern);
        tasks.spawn(async move {
            let _permit = permit;
            let start = Instant::now();
            let outcome = send(&client, &endpoint, &id, body, false).await;
            (outcome, start.elapsed().as_secs_f64() * 1000.0, id, phase)
        });
    }
    // Include the entire offered-load window, even at one request per second.
    sleep_until(began + Duration::from_secs(schedule.seconds as u64)).await;
    while let Some(result) = tasks.join_next().await {
        record_completion(
            &mut results,
            &mut phase_results,
            &mut verification_ids,
            result?,
        );
    }
    let load_seconds = began.elapsed().as_secs_f64();
    let load_finished_at = chrono::Utc::now();
    let after_load = queue(&client, &base, &token).await.ok();
    let drain_began = Instant::now();
    let mut drained = false;
    let mut final_queue = Value::Null;
    while drain_began.elapsed() < Duration::from_secs(options.drain_timeout_secs) {
        if let Ok(value) = queue(&client, &base, &token).await {
            drained = value["pending_events"] == 0;
            final_queue = value;
            if drained {
                break;
            }
        }
        sleep(Duration::from_millis(250)).await;
    }
    let _ = stop.send(true);
    let samples = sampler.await?;
    let drain_seconds = drain_began.elapsed().as_secs_f64();
    let mut verified = 0usize;
    for id in &verification_ids {
        if let Ok(response) = client
            .get(format!("{base}/api/v1/events/{id}"))
            .bearer_auth(&token)
            .send()
            .await
            && response.status().is_success()
            && let Ok(value) = response.json::<Value>().await
            && value["event_id"] == *id
        {
            verified += 1;
        }
    }
    let mut offset = 0usize;
    let phases: Vec<Value> = schedule.phases.iter().zip(&phase_results).enumerate().map(|(index,(phase,result))| {
        let start = offset; offset += phase.seconds;
        json!({"index":index,"rate":phase.rate,"seconds":phase.seconds,"start_offset_seconds":start,"end_offset_seconds":offset,"load":result.report(phase.rate*phase.seconds, phase.seconds as f64)})
    }).collect();
    let report = json!({"schema_version":1,"load_profile":if options.phases.is_empty(){"constant"}else{"phased"},"phases":phases,"started_at":started_at.to_rfc3339(),"load_finished_at":load_finished_at.to_rfc3339(),"finished_at":chrono::Utc::now().to_rfc3339(),"client_platform":{"os":std::env::consts::OS,"arch":std::env::consts::ARCH,"family":std::env::consts::FAMILY},"status":if !drained {"drain_timeout"} else if verified != verification_ids.len() {"verification_failed"} else {"completed"},"run_id":run_id,"client_profile":if cfg!(debug_assertions) {"debug"} else {"release"},"settings":{"base_url":base,"rate":if options.phases.is_empty(){Some(options.rate)}else{None},"seconds":schedule.seconds,"concurrency":options.concurrency,"payload_padding_bytes":options.payload_bytes,"payload_pattern":format!("{:?}",options.payload_pattern),"timeout_secs":options.timeout_secs,"http_version":"HTTP/1.1","tls_backend":"rustls","custom_ca":options.ca_cert.is_some(),"certificate_validation":true,"drain_timeout_secs":options.drain_timeout_secs},"methodology":{"load_model":"open_loop","histogram_storage_bytes":(schedule.phases.len()+1)*2*HISTOGRAM_BINS*std::mem::size_of::<u64>(),"phase_accounting":"Outcomes belong to scheduled phase, including late completions. Phase elapsed_seconds and rate denominator use scheduled duration; aggregate elapsed_seconds includes final in-flight completion. No phase-boundary drain or wait.","schedule_miss":"no available slot or scheduler over 10ms late; mutually exclusive reasons include both conditions; no deferred sends","payload":"synthetic printable ASCII padding, uncompressed, one issue; random is deterministic xorshift per ID, not SDK data","latency":"request task start to response, excluding schedule lag; histogram overflow quantiles are null","automatic_retries":false,"limitations":["Only first up to 100 acknowledged completions checked after drain; no crash injected","Queue samples include all server clients and existing data","Queue drain is not proof of zero loss","Target CPU, memory and disk resources must be collected separately"]},"load":results.report(scheduled,load_seconds),"verification":{"scope":"first up to 100 acknowledged completions; no crash injected","sampled":verification_ids.len(),"verified":verified},"queue_after_load":after_load,"initial_queue":initial,"queue_samples":samples,"final_queue":final_queue,"drained":drained,"drain_seconds":drain_seconds});
    let path = options
        .report
        .unwrap_or_else(|| root.join("target/capacity.json"));
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&path, serde_json::to_string_pretty(&report)? + "\n")?;
    println!("Report: {}\n{}", path.display(), report["load"]);
    ensure!(
        verified == verification_ids.len(),
        "sampled acknowledged events missing; report saved"
    );
    ensure!(drained, "queue did not drain before timeout; report saved");
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn options() -> Options {
        Options {
            base_url: "http://localhost".into(),
            ca_cert: None,
            dsn: None,
            config: None,
            read_token: None,
            rate: 1000,
            seconds: 60,
            phases: Vec::new(),
            concurrency: 128,
            payload_bytes: 1024,
            payload_pattern: PayloadPattern::Random,
            timeout_secs: 10,
            drain_timeout_secs: 120,
            report: None,
        }
    }
    #[test]
    fn validates_work_bounds() {
        let mut o = options();
        assert_eq!(o.validate().unwrap().events, 60000);
        o.rate = 0;
        assert!(o.validate().is_err());
        o.rate = 100000;
        o.seconds = 3600;
        assert!(o.validate().is_err());
        o.seconds = 1;
        o.concurrency = 0;
        assert!(o.validate().is_err());
    }
    #[test]
    fn phase_parser_and_combined_bounds_are_strict() {
        for invalid in ["", "1", "0:1", "1:0", "100001:1", "1:3601", "1:1:1", "a:1"] {
            assert!(invalid.parse::<Phase>().is_err(), "{invalid}");
        }
        let mut o = options();
        o.phases = vec!["100:2".parse().unwrap(), "200:3".parse().unwrap()];
        let schedule = o.validate().unwrap();
        assert_eq!((schedule.events, schedule.seconds), (800, 5));
        o.phases = vec!["1:1".parse().unwrap(); 9];
        assert!(o.validate().is_err());
        o.phases = vec!["1:1801".parse().unwrap(); 2];
        assert!(o.validate().is_err());
        o.phases = vec!["100000:51".parse().unwrap(); 2];
        assert!(o.validate().is_err());
        o.phases = vec!["1:450".parse().unwrap(); 8];
        assert_eq!(o.validate().unwrap().seconds, 3600);
    }

    #[test]
    fn phases_conflict_with_explicit_constant_flags_but_not_defaults() {
        use clap::Parser;
        #[derive(Parser)]
        struct Cli {
            #[command(flatten)]
            options: Options,
        }
        assert!(
            Cli::try_parse_from([
                "test",
                "--base-url",
                "http://localhost",
                "--phase",
                "1:1",
                "--phase",
                "2:1"
            ])
            .is_ok()
        );
        for flag in ["--rate", "--seconds"] {
            assert!(
                Cli::try_parse_from([
                    "test",
                    "--base-url",
                    "http://localhost",
                    "--phase",
                    "1:1",
                    flag,
                    "1"
                ])
                .is_err()
            );
        }
    }

    #[test]
    fn schedule_boundaries_do_not_insert_a_gap_or_reset_global_event_ids() {
        let mut o = options();
        o.phases = vec![
            "2:1".parse().unwrap(),
            "4:1".parse().unwrap(),
            "1:2".parse().unwrap(),
        ];
        let s = o.validate().unwrap();
        let actual: Vec<_> = (0..s.events)
            .map(|id| {
                let (phase, due) = s.due(id);
                (id, phase, due.as_secs_f64())
            })
            .collect();
        assert_eq!(
            actual,
            vec![
                (0, 0, 0.0),
                (1, 0, 0.5),
                (2, 1, 1.0),
                (3, 1, 1.25),
                (4, 1, 1.5),
                (5, 1, 1.75),
                (6, 2, 2.0),
                (7, 2, 3.0)
            ]
        );
    }
    #[test]
    fn accounts_for_every_scheduled_event() {
        let mut r = Results::default();
        r.record(&Outcome::Ack, 1.0);
        r.record(&Outcome::Rejected(503), 2.0);
        r.record(&Outcome::Ambiguous("timeout"), 3.0);
        r.record_miss(false, true);
        let report = r.report(4, 1.0);
        assert_eq!(report["sent"], 3);
        assert_eq!(report["acknowledged"], 1);
        assert_eq!(report["rejected"], 1);
        assert_eq!(report["ambiguous"], 1);
        assert_eq!(report["client_schedule_misses"], 1);
        assert_eq!(report["acknowledged_latency_ms"]["max"], 1.0);
    }

    #[tokio::test]
    async fn late_completion_remains_attributed_to_its_scheduled_phase() {
        let (release, wait) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async {
            wait.await.unwrap();
            (Outcome::Ack, 1500.0, "first".to_owned(), 0)
        });
        tasks.spawn(async { (Outcome::Rejected(503), 10.0, "second".to_owned(), 1) });
        let mut aggregate = Results::default();
        let mut phases = vec![Results::default(), Results::default()];
        let mut ids = Vec::new();
        record_completion(
            &mut aggregate,
            &mut phases,
            &mut ids,
            tasks.join_next().await.unwrap().unwrap(),
        );
        assert_eq!(phases[1].rejected, 1);
        assert_eq!(phases[0].ack, 0);
        release.send(()).unwrap();
        record_completion(
            &mut aggregate,
            &mut phases,
            &mut ids,
            tasks.join_next().await.unwrap().unwrap(),
        );
        assert_eq!(phases[0].ack, 1);
        assert_eq!(phases[1].ack, 0);
        assert_eq!(aggregate.ack, 1);
        assert_eq!(aggregate.rejected, 1);
        assert_eq!(ids, vec!["first"]);
        assert_eq!(
            phases[0].report(1, 1.0)["acknowledged_latency_ms"]["max"],
            1500.0
        );
    }
    #[test]
    fn missed_send_reasons_are_exclusive_and_exhaustive() {
        let mut results = Results::default();
        assert!(!results.record_miss(false, false));
        assert!(results.record_miss(true, false));
        assert!(results.record_miss(false, true));
        assert!(results.record_miss(true, true));
        let report = results.report(3, 1.0);
        assert_eq!(report["sent"], 0);
        assert_eq!(report["client_schedule_misses"], 3);
        assert_eq!(
            report["client_schedule_miss_reasons"],
            json!({"scheduler_late_only":1,"concurrency_exhausted_only":1,"scheduler_late_and_concurrency_exhausted":1})
        );
    }
    #[test]
    fn histogram_bounds_and_quantiles() {
        let mut l = Latencies::default();
        assert!(l.report().is_null());
        for i in 1..=100 {
            l.record(i as f64);
        }
        assert_eq!(l.report()["p99"], 99.0);
        l.record(65000.0);
        assert_eq!(l.report()["max"], 65000.0);
        assert_eq!(l.bins.len(), 600002);
    }
    #[test]
    fn payload_varies_by_id_and_pattern_preserves_declared_length() {
        let a = capacity_envelope(
            "http://key@localhost/1",
            "00000000000000000000000000000001",
            1024,
            PayloadPattern::Random,
        );
        let b = capacity_envelope(
            "http://key@localhost/1",
            "00000000000000000000000000000002",
            1024,
            PayloadPattern::Random,
        );
        let parse =
            |body: &str| -> Value { serde_json::from_str(body.lines().nth(2).unwrap()).unwrap() };
        assert_ne!(parse(&a)["extra"]["padding"], parse(&b)["extra"]["padding"]);
        assert_eq!(parse(&a)["extra"]["padding"].as_str().unwrap().len(), 1024);
        let header: Value = serde_json::from_str(a.lines().nth(1).unwrap()).unwrap();
        assert_eq!(header["length"], a.lines().nth(2).unwrap().len());
        let repeat = capacity_envelope("dsn", "id", 5, PayloadPattern::Repeat);
        assert_eq!(parse(&repeat)["extra"]["padding"], "xxxxx");
    }
    #[test]
    fn latency_overflow_is_not_reported_as_a_precise_quantile() {
        let mut l = Latencies::default();
        l.record(65000.0);
        assert!(l.report()["p99"].is_null());
        assert_eq!(l.report()["max"], 65000.0);
    }
    #[test]
    fn transport_configuration_rejects_misleading_or_invalid_ca_options() {
        let mut o = options();
        assert!(capacity_client(&o).is_ok());
        o.ca_cert = Some(PathBuf::from("missing.pem"));
        assert!(
            capacity_client(&o)
                .unwrap_err()
                .to_string()
                .contains("requires an HTTPS")
        );
        o.base_url = "https://localhost".into();
        assert!(
            capacity_client(&o)
                .unwrap_err()
                .to_string()
                .contains("read CA")
        );
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"not a PEM certificate").unwrap();
        o.ca_cert = Some(file.path().to_owned());
        assert!(capacity_client(&o).is_err());
        o.ca_cert = None;
        for base in [
            "ftp://localhost",
            "https://user:secret@localhost",
            "https://localhost/secret",
            "https://localhost?token=secret",
        ] {
            o.base_url = base.into();
            assert!(capacity_client(&o).is_err());
        }
    }
}
