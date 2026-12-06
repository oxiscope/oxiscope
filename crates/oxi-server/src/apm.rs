//! Sharded in-memory APM rollup aggregator, Zstd exemplar tail-sampler,
//! periodic SQLite flusher, retention pruner, and optional error forwarder.

use dashmap::DashMap;
use oxi_catalog::{
    IssueAlert, Store,
    apm::{
        ApmFlushBatch, ApmFlushStats, ApmProfileRecord, ApmRollupDelta, ApmSegmentRollupDelta,
        ApmSqlRollupDelta, ApmTraceRecord, CheckInRecord, ClientReportDelta, DeployActivityDelta,
        HIGH_ALLOCATIONS_CRITICAL, HIGH_ALLOCATIONS_WARN, SessionRollupDelta,
    },
    logs::{LogEntry, LogRollupDelta},
};
use oxi_ingest::{
    apm::{ClientReport, ExtractedCheckIn, ExtractedTransaction, LatencyHistogram, SessionBucket},
    logs::ExtractedLog,
    profile::ExtractedProfile,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;

#[derive(Clone, Debug)]
pub struct ApmConfig {
    pub flush_interval: Duration,
    pub max_active_endpoints: usize,
    pub max_exemplars_per_sec: usize,
    pub http_slots: usize,
    pub decode_slots: usize,
    pub trace_retention_days: u32,
    pub rollup_retention_days: u32,
    pub forward_errors_dsn: Option<String>,
    pub alert_webhook_url: Option<String>,
    pub alert_webhook_secret: Option<String>,
    pub alert_base_url: Option<String>,
    pub high_allocations_warn: u64,
    pub high_allocations_critical: u64,
    pub max_logs_per_sec: usize,
    pub ui_dir: Option<std::path::PathBuf>,
    pub mcp_allow_writes: bool,
}

impl Default for ApmConfig {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_millis(1000),
            max_active_endpoints: 4096,
            max_exemplars_per_sec: 32,
            http_slots: 128,
            decode_slots: 8,
            trace_retention_days: 7,
            rollup_retention_days: 90,
            forward_errors_dsn: None,
            alert_webhook_url: None,
            alert_webhook_secret: None,
            alert_base_url: None,
            high_allocations_warn: HIGH_ALLOCATIONS_WARN,
            high_allocations_critical: HIGH_ALLOCATIONS_CRITICAL,
            max_logs_per_sec: 2000,
            ui_dir: None,
            mcp_allow_writes: false,
        }
    }
}

pub fn hmac_sha256_hex(secret: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if secret.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(secret);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }
    let mut inner = [0x36u8; BLOCK_SIZE];
    let mut outer = [0x5cu8; BLOCK_SIZE];
    for (idx, b) in key_block.iter().enumerate() {
        inner[idx] ^= b;
        outer[idx] ^= b;
    }
    let mut inner_hasher = Sha256::new();
    inner_hasher.update(inner);
    inner_hasher.update(message);
    let inner_digest = inner_hasher.finalize();

    let mut outer_hasher = Sha256::new();
    outer_hasher.update(outer);
    outer_hasher.update(inner_digest);
    let outer_digest = outer_hasher.finalize();

    let mut out = String::with_capacity(64);
    for byte in outer_digest {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[derive(Clone)]
pub struct AlertNotifier {
    tx: tokio::sync::mpsc::Sender<IssueAlert>,
}

impl AlertNotifier {
    pub fn start(
        webhook_url: &str,
        webhook_secret: Option<&str>,
        base_url: Option<&str>,
    ) -> anyhow::Result<Self> {
        let parsed = url::Url::parse(webhook_url)?;
        anyhow::ensure!(
            matches!(parsed.scheme(), "http" | "https"),
            "alert-webhook-url must use http or https"
        );
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;
        let target = parsed.to_string();
        let secret = webhook_secret
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let base_origin = base_url
            .map(|s| s.trim().trim_end_matches('/'))
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let (tx, mut rx) = tokio::sync::mpsc::channel::<IssueAlert>(256);
        tokio::spawn(async move {
            while let Some(alert) = rx.recv().await {
                let issue_id = alert.issue["id"].as_str().unwrap_or("");
                let title = alert.issue["title"].as_str().unwrap_or("Issue Alert");
                let text = format!("[Oxiscope] {} — {}", alert.kind, title);
                let action = if alert.kind == "issue.regression" {
                    "regression"
                } else {
                    "created"
                };
                let web_url = base_origin
                    .as_deref()
                    .map(|origin| format!("{origin}/ui/#issue={issue_id}"));
                let raw_body = json!({
                    "action": action,
                    "event": alert.kind,
                    "text": text,
                    "issue": alert.issue,
                    "data": {
                        "issue": {
                            "id": issue_id,
                            "title": title,
                            "culprit": alert.issue["culprit"],
                            "level": alert.issue["level"],
                            "status": alert.issue["status"],
                            "web_url": web_url,
                        }
                    }
                })
                .to_string();
                let ts_sec = (now_millis() / 1000).to_string();
                let mut req = client
                    .post(&target)
                    .header("content-type", "application/json")
                    .header("sentry-hook-resource", "issue")
                    .header("sentry-hook-timestamp", &ts_sec)
                    .header("x-oxiscope-timestamp", &ts_sec);
                if let Some(sec) = secret.as_deref() {
                    let sig = hmac_sha256_hex(sec.as_bytes(), raw_body.as_bytes());
                    req = req
                        .header("sentry-hook-signature", &sig)
                        .header("x-oxiscope-signature", &sig);
                }
                let _ = req.body(raw_body).send().await;
            }
        });
        Ok(Self { tx })
    }

    pub fn notify_all(&self, alerts: Vec<IssueAlert>) {
        for alert in alerts {
            let _ = self.tx.try_send(alert);
        }
    }
}

#[derive(Debug)]
pub struct ApmOverload;

#[derive(Clone, Hash, PartialEq, Eq)]
struct RollupKey {
    project_id: i64,
    environment: String,
    transaction_name: String,
    op: String,
    bucket_minute: i64,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct SegmentRollupKey {
    project_id: i64,
    environment: String,
    transaction_name: String,
    segment: String,
    bucket_minute: i64,
}

#[derive(Default)]
struct SegmentRollupAcc {
    count: u64,
    sum_duration_us: u64,
    histogram: LatencyHistogram,
}

#[derive(Default)]
struct RollupAcc {
    platform: String,
    count: u64,
    error_count: u64,
    n_plus_one_count: u64,
    sum_duration_us: u64,
    sum_db_us: u64,
    sum_view_us: u64,
    sum_cache_us: u64,
    sum_http_us: u64,
    sum_app_us: u64,
    sum_allocations: u64,
    histogram: LatencyHistogram,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct SessionKey {
    project_id: i64,
    environment: String,
    release_name: String,
    bucket_minute: i64,
}

#[derive(Default)]
struct SessionAcc {
    total_sessions: u64,
    errored_sessions: u64,
    crashed_sessions: u64,
    abnormal_sessions: u64,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct SqlRollupKey {
    project_id: i64,
    environment: String,
    transaction_name: String,
    sql_fingerprint: String,
    bucket_minute: i64,
}

struct SqlRollupAcc {
    sample_sql: String,
    source_location: Option<String>,
    call_stack_json: Option<String>,
    exec_count: u64,
    tx_count: u64,
    n_plus_one_tx_count: u64,
    sum_duration_us: u64,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct ClientReportKey {
    project_id: i64,
    bucket_minute: i64,
    reason: String,
    category: String,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct DeployKey {
    project_id: i64,
    environment: String,
    release_name: String,
}

struct DeployAcc {
    first_seen_ms: i64,
    last_seen_ms: i64,
    tx_count: u64,
    error_count: u64,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct LogRollupKey {
    project_id: i64,
    environment: String,
    service_name: String,
    level: String,
    pattern_fingerprint: String,
    bucket_minute: i64,
}

struct LogRollupAcc {
    sample_template: String,
    sample_body: String,
    sample_trace_id: Option<String>,
    count: u64,
}

enum ControlMsg {
    Flush(oneshot::Sender<anyhow::Result<ApmFlushStats>>),
    Shutdown,
}

struct SharedState {
    config: ApmConfig,
    notifier: Option<AlertNotifier>,
    rollups: DashMap<RollupKey, RollupAcc>,
    segment_rollups: DashMap<SegmentRollupKey, SegmentRollupAcc>,
    sql_rollups: DashMap<SqlRollupKey, SqlRollupAcc>,
    client_reports: DashMap<ClientReportKey, u64>,
    sessions: DashMap<SessionKey, SessionAcc>,
    deploys: DashMap<DeployKey, DeployAcc>,
    log_rollups: DashMap<LogRollupKey, LogRollupAcc>,
    check_ins: Mutex<Vec<CheckInRecord>>,
    traces: Mutex<Vec<ApmTraceRecord>>,
    profiles: Mutex<Vec<ApmProfileRecord>>,
    logs: Mutex<Vec<LogEntry>>,
    sample_seq: AtomicU64,
    exemplar_window: AtomicU64,
    log_window: AtomicU64,
    alive: AtomicBool,
}

struct Inner {
    shared: Arc<SharedState>,
    control: Option<mpsc::SyncSender<ControlMsg>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(tx) = self.control.take() {
            let _ = tx.send(ControlMsg::Shutdown);
        }
        if let Ok(thread) = self.thread.get_mut()
            && let Some(thread) = thread.take()
        {
            let _ = thread.join();
        }
    }
}

#[derive(Clone)]
pub struct ApmAggregator(Arc<Inner>);

impl ApmAggregator {
    pub fn start(
        store: Store,
        config: ApmConfig,
        notifier: Option<AlertNotifier>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (Duration::from_millis(50)..=Duration::from_secs(60)).contains(&config.flush_interval),
            "APM flush interval must be between 50ms and 60s"
        );
        anyhow::ensure!(
            config.max_active_endpoints >= 16,
            "max_active_endpoints must be at least 16"
        );
        anyhow::ensure!(config.http_slots >= 16, "http_slots must be at least 16");
        anyhow::ensure!(config.decode_slots >= 1, "decode_slots must be at least 1");

        let shared = Arc::new(SharedState {
            config: config.clone(),
            notifier,
            rollups: DashMap::with_shard_amount(64),
            segment_rollups: DashMap::with_shard_amount(32),
            sql_rollups: DashMap::with_shard_amount(64),
            client_reports: DashMap::new(),
            sessions: DashMap::new(),
            deploys: DashMap::new(),
            log_rollups: DashMap::with_shard_amount(32),
            check_ins: Mutex::new(Vec::with_capacity(64)),
            traces: Mutex::new(Vec::with_capacity(64)),
            profiles: Mutex::new(Vec::with_capacity(64)),
            logs: Mutex::new(Vec::with_capacity(128)),
            sample_seq: AtomicU64::new(0),
            exemplar_window: AtomicU64::new(0),
            log_window: AtomicU64::new(0),
            alive: AtomicBool::new(true),
        });
        let mut store = store;
        let (control_tx, control_rx) = mpsc::sync_channel::<ControlMsg>(64);
        let thread_shared = shared.clone();
        let thread = std::thread::Builder::new()
            .name("apm-flusher".into())
            .spawn(move || {
                let mut last_prune = Instant::now();
                loop {
                    match control_rx.recv_timeout(thread_shared.config.flush_interval) {
                        Ok(ControlMsg::Flush(reply)) => {
                            let res = flush_once(&mut store, &thread_shared);
                            let _ = reply.send(res);
                        }
                        Ok(ControlMsg::Shutdown) => {
                            let _ = flush_once(&mut store, &thread_shared);
                            break;
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            if let Err(err) = flush_once(&mut store, &thread_shared) {
                                eprintln!("apm flush failed: {err}");
                            }
                            if last_prune.elapsed() >= Duration::from_secs(60) {
                                last_prune = Instant::now();
                                let now_ms = now_millis();
                                let trace_before = now_ms
                                    - i64::from(thread_shared.config.trace_retention_days)
                                        * 86_400_000;
                                let rollup_before = (now_ms
                                    - i64::from(thread_shared.config.rollup_retention_days)
                                        * 86_400_000)
                                    .div_euclid(60_000);
                                if let Err(err) = store.prune_apm(trace_before, rollup_before, 5000)
                                {
                                    eprintln!("apm prune failed: {err}");
                                }
                            }
                        }
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            let _ = flush_once(&mut store, &thread_shared);
                            break;
                        }
                    }
                }
                thread_shared.alive.store(false, Ordering::Relaxed);
            })?;

        Ok(Self(Arc::new(Inner {
            shared,
            control: Some(control_tx),
            thread: Mutex::new(Some(thread)),
        })))
    }

    pub fn alive(&self) -> bool {
        self.0.shared.alive.load(Ordering::Relaxed)
    }

    pub fn record_telemetry(
        &self,
        project_id: i64,
        transactions: Vec<ExtractedTransaction>,
        profiles: Vec<ExtractedProfile>,
        sessions: Vec<SessionBucket>,
        check_ins: Vec<ExtractedCheckIn>,
        client_reports: Vec<ClientReport>,
    ) -> Result<(), ApmOverload> {
        let shared = &self.0.shared;
        let hard_cap = shared.config.max_active_endpoints.saturating_mul(4);
        if (!transactions.is_empty() || !profiles.is_empty()) && shared.rollups.len() >= hard_cap {
            return Err(ApmOverload);
        }

        let mut profiled_tx_ids: HashSet<String> = HashSet::new();
        let mut profiled_trace_ids: HashSet<String> = HashSet::new();
        if !profiles.is_empty() {
            let mut buffered_profiles = Vec::with_capacity(profiles.len());
            for prof in profiles {
                if let Some(tid) = prof.transaction_id.as_ref() {
                    profiled_tx_ids.insert(tid.clone());
                }
                if let Some(trid) = prof.trace_id.as_ref() {
                    profiled_trace_ids.insert(trid.clone());
                }
                if let Ok(payload_zstd) = zstd::bulk::compress(&prof.compact_payload, 1) {
                    buffered_profiles.push(ApmProfileRecord {
                        profile_id: prof.profile_id,
                        project_id,
                        transaction_id: prof.transaction_id,
                        trace_id: prof.trace_id,
                        transaction_name: prof.transaction_name,
                        environment: prof.environment,
                        release_name: prof.release_name,
                        platform: prof.platform,
                        timestamp_ms: prof.timestamp_ms,
                        duration_us: prof.duration_us,
                        sample_count: prof.sample_count,
                        top_function: prof.top_function,
                        payload_zstd,
                    });
                }
            }
            if !buffered_profiles.is_empty()
                && let Ok(mut guard) = shared.profiles.lock()
            {
                for rec in buffered_profiles {
                    if guard.len() >= 256 {
                        break;
                    }
                    guard.push(rec);
                }
            }
        }

        let fallback_minute = now_millis().div_euclid(60_000);
        for report in client_reports {
            let bucket_minute = report
                .timestamp
                .map(|t| (t.0 / 1000).div_euclid(60_000))
                .unwrap_or(fallback_minute);
            for item in report.discarded_events {
                let key = ClientReportKey {
                    project_id,
                    bucket_minute,
                    reason: item.reason,
                    category: item.category,
                };
                *shared.client_reports.entry(key).or_insert(0) += item.quantity;
            }
        }

        if shared.sessions.len() < hard_cap {
            for s in sessions {
                let ts_ms = s.bucket_minute.saturating_mul(60_000);
                if !s.release.trim().is_empty() && shared.deploys.len() < hard_cap {
                    let d_key = DeployKey {
                        project_id,
                        environment: s.environment.clone(),
                        release_name: s.release.clone(),
                    };
                    let mut d_acc = shared.deploys.entry(d_key).or_insert_with(|| DeployAcc {
                        first_seen_ms: ts_ms,
                        last_seen_ms: ts_ms,
                        tx_count: 0,
                        error_count: 0,
                    });
                    d_acc.first_seen_ms = d_acc.first_seen_ms.min(ts_ms);
                    d_acc.last_seen_ms = d_acc.last_seen_ms.max(ts_ms);
                }
                let key = SessionKey {
                    project_id,
                    environment: s.environment,
                    release_name: s.release,
                    bucket_minute: s.bucket_minute,
                };
                let mut acc = shared.sessions.entry(key).or_default();
                acc.total_sessions = acc.total_sessions.saturating_add(s.total);
                acc.errored_sessions = acc.errored_sessions.saturating_add(s.errored);
                acc.crashed_sessions = acc.crashed_sessions.saturating_add(s.crashed);
                acc.abnormal_sessions = acc.abnormal_sessions.saturating_add(s.abnormal);
            }
        }

        if !check_ins.is_empty()
            && let Ok(mut guard) = shared.check_ins.lock()
        {
            for ci in check_ins {
                if guard.len() >= 4096 {
                    break;
                }
                guard.push(CheckInRecord {
                    check_in_id: ci.check_in_id,
                    project_id,
                    monitor_slug: ci.monitor_slug,
                    environment: ci.environment,
                    release_name: ci.release_name,
                    status: ci.status,
                    duration_ms: ci.duration_ms,
                    timestamp_ms: ci.timestamp_ms,
                    schedule_type: ci.schedule_type,
                    schedule_value: ci.schedule_value,
                });
            }
        }

        for tx in transactions {
            let bucket_minute = tx.timestamp_ms.div_euclid(60_000);
            let mut tx_name = tx.transaction_name.clone();
            let mut key = RollupKey {
                project_id,
                environment: tx.environment.clone(),
                transaction_name: tx_name.clone(),
                op: tx.op.clone(),
                bucket_minute,
            };
            if shared.rollups.len() >= shared.config.max_active_endpoints
                && !shared.rollups.contains_key(&key)
            {
                tx_name = "<other>".to_owned();
                key.transaction_name = tx_name.clone();
            }

            let endpoint_minute_count = {
                let mut entry = shared.rollups.entry(key).or_default();
                if entry.platform.is_empty()
                    || (entry.platform == "unknown" && tx.platform != "unknown")
                {
                    entry.platform = tx.platform.clone();
                }
                entry.count = entry.count.saturating_add(1);
                if tx.is_error {
                    entry.error_count = entry.error_count.saturating_add(1);
                }
                if tx.has_n_plus_one {
                    entry.n_plus_one_count = entry.n_plus_one_count.saturating_add(1);
                }
                entry.sum_duration_us = entry.sum_duration_us.saturating_add(tx.duration_us);
                entry.sum_db_us = entry.sum_db_us.saturating_add(tx.db_us);
                entry.sum_view_us = entry.sum_view_us.saturating_add(tx.view_us);
                entry.sum_cache_us = entry.sum_cache_us.saturating_add(tx.cache_us);
                entry.sum_http_us = entry.sum_http_us.saturating_add(tx.http_us);
                entry.sum_app_us = entry.sum_app_us.saturating_add(tx.app_us);
                entry.sum_allocations = entry.sum_allocations.saturating_add(tx.allocations);
                entry.histogram.record_us(tx.duration_us);
                entry.count
            };

            if tx_name != "<other>" && shared.segment_rollups.len() < hard_cap * 4 {
                let seg_key = SegmentRollupKey {
                    project_id,
                    environment: tx.environment.clone(),
                    transaction_name: tx_name.clone(),
                    segment: tx.segment.clone(),
                    bucket_minute,
                };
                let mut seg_acc = shared.segment_rollups.entry(seg_key).or_default();
                seg_acc.count = seg_acc.count.saturating_add(1);
                seg_acc.sum_duration_us = seg_acc.sum_duration_us.saturating_add(tx.duration_us);
                seg_acc.histogram.record_us(tx.duration_us);
            }

            if tx_name != "<other>" && shared.sql_rollups.len() < hard_cap * 4 {
                for sql in &tx.sql_groups {
                    let sql_key = SqlRollupKey {
                        project_id,
                        environment: tx.environment.clone(),
                        transaction_name: tx_name.clone(),
                        sql_fingerprint: sql.fingerprint.clone(),
                        bucket_minute,
                    };
                    let call_stack_json = (!sql.call_stack.is_empty())
                        .then(|| serde_json::to_string(&sql.call_stack).ok())
                        .flatten();
                    let mut entry =
                        shared
                            .sql_rollups
                            .entry(sql_key)
                            .or_insert_with(|| SqlRollupAcc {
                                sample_sql: sql.sample_sql.clone(),
                                source_location: sql.source_location.clone(),
                                call_stack_json: call_stack_json.clone(),
                                exec_count: 0,
                                tx_count: 0,
                                n_plus_one_tx_count: 0,
                                sum_duration_us: 0,
                            });
                    entry.exec_count = entry.exec_count.saturating_add(sql.exec_count);
                    entry.tx_count = entry.tx_count.saturating_add(1);
                    if sql.is_n_plus_one {
                        entry.n_plus_one_tx_count = entry.n_plus_one_tx_count.saturating_add(1);
                    }
                    entry.sum_duration_us =
                        entry.sum_duration_us.saturating_add(sql.sum_duration_us);
                    if entry.source_location.is_none() && sql.source_location.is_some() {
                        entry.source_location = sql.source_location.clone();
                    }
                    if sql.call_stack.len() > 1
                        && entry.call_stack_json.as_deref().is_none_or(|prev| {
                            prev.len() < call_stack_json.as_deref().map_or(0, str::len)
                        })
                    {
                        entry.call_stack_json = call_stack_json;
                    }
                }
            }

            if let Some(rel) = tx
                .release_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && shared.deploys.len() < hard_cap
            {
                let d_key = DeployKey {
                    project_id,
                    environment: tx.environment.clone(),
                    release_name: rel.to_owned(),
                };
                let mut d_acc = shared.deploys.entry(d_key).or_insert_with(|| DeployAcc {
                    first_seen_ms: tx.timestamp_ms,
                    last_seen_ms: tx.timestamp_ms,
                    tx_count: 0,
                    error_count: 0,
                });
                d_acc.first_seen_ms = d_acc.first_seen_ms.min(tx.timestamp_ms);
                d_acc.last_seen_ms = d_acc.last_seen_ms.max(tx.timestamp_ms);
                d_acc.tx_count = d_acc.tx_count.saturating_add(1);
                if tx.is_error {
                    d_acc.error_count = d_acc.error_count.saturating_add(1);
                }
            }

            let is_profiled = profiled_tx_ids.contains(&tx.event_id)
                || tx
                    .trace_id
                    .as_deref()
                    .is_some_and(|id| profiled_trace_ids.contains(id));

            if let Some(reason) =
                choose_sample_reason(shared, &tx, is_profiled, endpoint_minute_count)
                && let Ok(payload_zstd) = zstd::bulk::compress(&tx.raw_payload, 1)
                && let Ok(mut guard) = shared.traces.lock()
                && guard.len() < 512
            {
                guard.push(ApmTraceRecord {
                    event_id: tx.event_id,
                    project_id,
                    trace_id: tx.trace_id,
                    transaction_name: tx.transaction_name,
                    segment: tx.segment,
                    environment: tx.environment,
                    release_name: tx.release_name,
                    platform: tx.platform,
                    op: tx.op,
                    status: tx.status,
                    timestamp_ms: tx.timestamp_ms,
                    duration_us: tx.duration_us,
                    db_us: tx.db_us,
                    view_us: tx.view_us,
                    cache_us: tx.cache_us,
                    http_us: tx.http_us,
                    app_us: tx.app_us,
                    span_count: tx.span_count,
                    allocations: tx.allocations,
                    has_n_plus_one: tx.has_n_plus_one,
                    sample_reason: reason.to_owned(),
                    payload_zstd,
                });
            }
        }
        Ok(())
    }

    pub fn record_logs(&self, project_id: i64, logs: Vec<ExtractedLog>) -> Result<(), ApmOverload> {
        if logs.is_empty() {
            return Ok(());
        }
        let shared = &self.0.shared;
        let cap = shared.config.max_active_endpoints.saturating_mul(8);
        if shared.log_rollups.len() >= cap {
            return Err(ApmOverload);
        }
        let mut store_candidates = Vec::new();
        for log in logs {
            let bucket_minute = log.timestamp_ms.div_euclid(60_000);
            let key = LogRollupKey {
                project_id,
                environment: log.environment.clone(),
                service_name: log.service_name.clone(),
                level: log.level.clone(),
                pattern_fingerprint: log.pattern_fingerprint.clone(),
                bucket_minute,
            };
            {
                let mut acc = shared
                    .log_rollups
                    .entry(key)
                    .or_insert_with(|| LogRollupAcc {
                        sample_template: log.pattern_template.clone(),
                        sample_body: log.body.chars().take(240).collect(),
                        sample_trace_id: log.trace_id.clone(),
                        count: 0,
                    });
                acc.count = acc.count.saturating_add(1);
                if acc.sample_trace_id.is_none() && log.trace_id.is_some() {
                    acc.sample_trace_id = log.trace_id.clone();
                }
            }
            let high_priority = log.severity_number >= 17 || log.trace_id.is_some();
            if high_priority
                || take_per_sec_slot(&shared.log_window, shared.config.max_logs_per_sec as u32)
            {
                store_candidates.push(LogEntry { project_id, log });
            }
        }
        if !store_candidates.is_empty()
            && let Ok(mut guard) = shared.logs.lock()
        {
            for entry in store_candidates {
                if guard.len() >= 8192 {
                    break;
                }
                guard.push(entry);
            }
        }
        Ok(())
    }

    pub async fn flush_now(&self) -> anyhow::Result<ApmFlushStats> {
        let (tx, rx) = oneshot::channel();
        self.0
            .control
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("apm flusher stopped"))?
            .send(ControlMsg::Flush(tx))
            .map_err(|_| anyhow::anyhow!("apm flusher unavailable"))?;
        rx.await
            .map_err(|_| anyhow::anyhow!("apm flusher dropped"))?
    }
}

fn take_per_sec_slot(window: &AtomicU64, cap: u32) -> bool {
    let cap = cap.max(1);
    let sec = (now_millis() / 1000).max(0) as u32;
    let mut cur = window.load(Ordering::Relaxed);
    loop {
        let cur_sec = (cur >> 32) as u32;
        let cur_cnt = (cur & 0xFFFF_FFFF) as u32;
        let next_cnt = if cur_sec == sec {
            if cur_cnt >= cap {
                return false;
            }
            cur_cnt + 1
        } else {
            1
        };
        let next = (u64::from(sec) << 32) | u64::from(next_cnt);
        match window.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(observed) => cur = observed,
        }
    }
}

fn choose_sample_reason(
    shared: &SharedState,
    tx: &ExtractedTransaction,
    is_profiled: bool,
    endpoint_minute_count: u64,
) -> Option<&'static str> {
    let reason = if tx.is_error {
        "error"
    } else if tx.has_n_plus_one {
        "n_plus_one"
    } else if shared.config.high_allocations_warn > 0
        && tx.allocations >= shared.config.high_allocations_warn
    {
        "high_allocations"
    } else if is_profiled {
        "profiled"
    } else if tx.duration_us >= 250_000 {
        "slow"
    } else if endpoint_minute_count <= 16
        || (shared.sample_seq.fetch_add(1, Ordering::Relaxed) & 15) == 0
    {
        "baseline"
    } else {
        return None;
    };

    let limit = if tx.is_error {
        (shared.config.max_exemplars_per_sec * 2) as u32
    } else if is_profiled {
        (shared.config.max_exemplars_per_sec * 4) as u32
    } else {
        shared.config.max_exemplars_per_sec as u32
    };
    take_per_sec_slot(&shared.exemplar_window, limit).then_some(reason)
}

fn flush_once(store: &mut Store, shared: &SharedState) -> anyhow::Result<ApmFlushStats> {
    let mut batch = ApmFlushBatch::default();

    let rollup_keys: Vec<RollupKey> = shared.rollups.iter().map(|r| r.key().clone()).collect();
    for k in rollup_keys {
        if let Some((key, acc)) = shared.rollups.remove(&k) {
            batch.rollups.push(ApmRollupDelta {
                project_id: key.project_id,
                environment: key.environment,
                transaction_name: key.transaction_name,
                op: key.op,
                platform: if acc.platform.is_empty() {
                    "unknown".into()
                } else {
                    acc.platform
                },
                bucket_minute: key.bucket_minute,
                count: acc.count,
                error_count: acc.error_count,
                n_plus_one_count: acc.n_plus_one_count,
                sum_duration_us: acc.sum_duration_us,
                sum_db_us: acc.sum_db_us,
                sum_view_us: acc.sum_view_us,
                sum_cache_us: acc.sum_cache_us,
                sum_http_us: acc.sum_http_us,
                sum_app_us: acc.sum_app_us,
                sum_allocations: acc.sum_allocations,
                histogram: acc.histogram,
            });
        }
    }

    let seg_keys: Vec<SegmentRollupKey> = shared
        .segment_rollups
        .iter()
        .map(|r| r.key().clone())
        .collect();
    for k in seg_keys {
        if let Some((key, acc)) = shared.segment_rollups.remove(&k) {
            batch.segment_rollups.push(ApmSegmentRollupDelta {
                project_id: key.project_id,
                environment: key.environment,
                transaction_name: key.transaction_name,
                segment: key.segment,
                bucket_minute: key.bucket_minute,
                count: acc.count,
                sum_duration_us: acc.sum_duration_us,
                histogram: acc.histogram,
            });
        }
    }

    let sql_keys: Vec<SqlRollupKey> = shared.sql_rollups.iter().map(|r| r.key().clone()).collect();
    for k in sql_keys {
        if let Some((key, acc)) = shared.sql_rollups.remove(&k) {
            batch.sql_rollups.push(ApmSqlRollupDelta {
                project_id: key.project_id,
                environment: key.environment,
                transaction_name: key.transaction_name,
                sql_fingerprint: key.sql_fingerprint,
                bucket_minute: key.bucket_minute,
                sample_sql: acc.sample_sql,
                source_location: acc.source_location,
                call_stack_json: acc.call_stack_json,
                exec_count: acc.exec_count,
                tx_count: acc.tx_count,
                n_plus_one_tx_count: acc.n_plus_one_tx_count,
                sum_duration_us: acc.sum_duration_us,
            });
        }
    }

    let cr_keys: Vec<ClientReportKey> = shared
        .client_reports
        .iter()
        .map(|r| r.key().clone())
        .collect();
    for k in cr_keys {
        if let Some((key, quantity)) = shared.client_reports.remove(&k) {
            batch.client_reports.push(ClientReportDelta {
                project_id: key.project_id,
                bucket_minute: key.bucket_minute,
                reason: key.reason,
                category: key.category,
                quantity,
            });
        }
    }

    let sess_keys: Vec<SessionKey> = shared.sessions.iter().map(|r| r.key().clone()).collect();
    for k in sess_keys {
        if let Some((key, acc)) = shared.sessions.remove(&k) {
            batch.sessions.push(SessionRollupDelta {
                project_id: key.project_id,
                environment: key.environment,
                release_name: key.release_name,
                bucket_minute: key.bucket_minute,
                total_sessions: acc.total_sessions,
                errored_sessions: acc.errored_sessions,
                crashed_sessions: acc.crashed_sessions,
                abnormal_sessions: acc.abnormal_sessions,
            });
        }
    }

    let deploy_keys: Vec<DeployKey> = shared.deploys.iter().map(|r| r.key().clone()).collect();
    for k in deploy_keys {
        if let Some((key, acc)) = shared.deploys.remove(&k) {
            batch.deploys.push(DeployActivityDelta {
                project_id: key.project_id,
                environment: key.environment,
                release_name: key.release_name,
                first_seen_ms: acc.first_seen_ms,
                last_seen_ms: acc.last_seen_ms,
                tx_count: acc.tx_count,
                error_count: acc.error_count,
            });
        }
    }

    if let Ok(mut guard) = shared.check_ins.lock()
        && !guard.is_empty()
    {
        batch.check_ins = std::mem::take(&mut *guard);
    }

    if let Ok(mut guard) = shared.traces.lock()
        && !guard.is_empty()
    {
        batch.traces = std::mem::take(&mut *guard);
    }

    if let Ok(mut guard) = shared.profiles.lock()
        && !guard.is_empty()
    {
        batch.profiles = std::mem::take(&mut *guard);
    }

    let log_keys: Vec<LogRollupKey> = shared.log_rollups.iter().map(|r| r.key().clone()).collect();
    for k in log_keys {
        if let Some((key, acc)) = shared.log_rollups.remove(&k) {
            batch.log_rollups.push(LogRollupDelta {
                project_id: key.project_id,
                environment: key.environment,
                service_name: key.service_name,
                level: key.level,
                pattern_fingerprint: key.pattern_fingerprint,
                bucket_minute: key.bucket_minute,
                sample_template: acc.sample_template,
                sample_body: acc.sample_body,
                sample_trace_id: acc.sample_trace_id,
                count: acc.count,
            });
        }
    }

    if let Ok(mut guard) = shared.logs.lock()
        && !guard.is_empty()
    {
        batch.logs = std::mem::take(&mut *guard);
    }

    let stats = store.flush_apm_batch(&batch)?;
    if let Some(notifier) = shared.notifier.as_ref()
        && !stats.alerts.is_empty()
    {
        notifier.notify_all(stats.alerts.clone());
    }
    Ok(stats)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Clone)]
pub struct ErrorForwarder {
    tx: tokio::sync::mpsc::Sender<Vec<Value>>,
}

impl ErrorForwarder {
    pub fn start(dsn_str: &str) -> anyhow::Result<Self> {
        let dsn = url::Url::parse(dsn_str)?;
        anyhow::ensure!(
            matches!(dsn.scheme(), "http" | "https") && !dsn.username().is_empty(),
            "forward-errors-dsn must be a valid Sentry DSN"
        );
        let project = dsn.path().trim_matches('/').to_owned();
        anyhow::ensure!(
            !project.is_empty(),
            "forward-errors-dsn must include a project path"
        );
        let key = dsn.username().to_owned();
        let mut endpoint = dsn.clone();
        let _ = endpoint.set_username("");
        let _ = endpoint.set_password(None);
        endpoint.set_path(&format!("/api/{project}/envelope/"));
        let target_url = endpoint.to_string();
        let auth_header = format!("Sentry sentry_version=7, sentry_key={key}");
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;

        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<Value>>(256);
        tokio::spawn(async move {
            while let Some(events) = rx.recv().await {
                if events.is_empty() {
                    continue;
                }
                let mut body = String::from("{}\n");
                for ev in &events {
                    let line = ev.to_string();
                    body.push_str(&format!(
                        "{{\"type\":\"event\",\"length\":{}}}\n{}\n",
                        line.len(),
                        line
                    ));
                }
                let _ = client
                    .post(&target_url)
                    .header("content-type", "application/x-sentry-envelope")
                    .header("x-sentry-auth", &auth_header)
                    .body(body)
                    .send()
                    .await;
            }
        });

        Ok(Self { tx })
    }

    pub fn forward(&self, events: Vec<Value>) {
        if !events.is_empty() {
            let _ = self.tx.try_send(events);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_rfc2104_hmac_sha256_hex() {
        assert_eq!(
            hmac_sha256_hex(b"key", b"The quick brown fox jumps over the lazy dog"),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
        let long_secret = vec![b'x'; 80];
        assert_eq!(hmac_sha256_hex(&long_secret, b"hello").len(), 64);
    }
}
