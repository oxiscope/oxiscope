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
    otlp::{OtlpSpan, assemble_transactions, span_is_local_root_candidate},
    profile::ExtractedProfile,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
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
    pub otlp_trace_idle: Duration,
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
            otlp_trace_idle: Duration::from_millis(5000),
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
    weighted_count: f64,
    weighted_duration_us: f64,
    histogram: LatencyHistogram,
}

#[derive(Default)]
struct RollupAcc {
    platform: String,
    handler_name: Option<String>,
    route_name: Option<String>,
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
    approx_alloc_count: u64,
    sum_gc_us: u64,
    weighted_count: f64,
    weighted_error_count: f64,
    weighted_n_plus_one_count: f64,
    weighted_duration_us: f64,
    weighted_db_us: f64,
    weighted_view_us: f64,
    weighted_cache_us: f64,
    weighted_http_us: f64,
    weighted_app_us: f64,
    weighted_allocations: f64,
    weighted_gc_us: f64,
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
    weighted_exec_count: f64,
    weighted_tx_count: f64,
    weighted_n_plus_one_tx_count: f64,
    weighted_duration_us: f64,
}

#[derive(Default)]
struct BaselineSamplerState {
    bucket_minute: i64,
    seen_baseline: u64,
    kept_baseline: u64,
    pending_weight: f64,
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
    baseline_sampler: DashMap<(i64, String), BaselineSamplerState>,
    check_ins: Mutex<Vec<CheckInRecord>>,
    traces: Mutex<Vec<ApmTraceRecord>>,
    profiles: Mutex<Vec<ApmProfileRecord>>,
    logs: Mutex<Vec<LogEntry>>,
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
            baseline_sampler: DashMap::with_shard_amount(32),
            check_ins: Mutex::new(Vec::with_capacity(64)),
            traces: Mutex::new(Vec::with_capacity(64)),
            profiles: Mutex::new(Vec::with_capacity(64)),
            logs: Mutex::new(Vec::with_capacity(128)),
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

            let w = if tx.sample_weight.is_finite() && tx.sample_weight > 0.0 {
                tx.sample_weight
            } else {
                1.0
            };
            let hist_w = oxi_ingest::apm::sample_weight_to_hist_units(w);

            {
                let mut entry = shared.rollups.entry(key).or_default();
                if entry.platform.is_empty()
                    || (entry.platform == "unknown" && tx.platform != "unknown")
                {
                    entry.platform = tx.platform.clone();
                }
                if entry.handler_name.is_none() {
                    entry.handler_name = tx.handler_name.clone();
                }
                if entry.route_name.is_none() {
                    entry.route_name = tx.route_name.clone();
                }
                entry.count = entry.count.saturating_add(1);
                if tx.is_error {
                    entry.error_count = entry.error_count.saturating_add(1);
                    entry.weighted_error_count += w;
                }
                if tx.has_n_plus_one {
                    entry.n_plus_one_count = entry.n_plus_one_count.saturating_add(1);
                    entry.weighted_n_plus_one_count += w;
                }
                entry.sum_duration_us = entry.sum_duration_us.saturating_add(tx.duration_us);
                entry.sum_db_us = entry.sum_db_us.saturating_add(tx.db_us);
                entry.sum_view_us = entry.sum_view_us.saturating_add(tx.view_us);
                entry.sum_cache_us = entry.sum_cache_us.saturating_add(tx.cache_us);
                entry.sum_http_us = entry.sum_http_us.saturating_add(tx.http_us);
                entry.sum_app_us = entry.sum_app_us.saturating_add(tx.app_us);
                entry.sum_allocations = entry.sum_allocations.saturating_add(tx.allocations);
                if tx.allocations_approximate {
                    entry.approx_alloc_count = entry.approx_alloc_count.saturating_add(1);
                }
                entry.sum_gc_us = entry.sum_gc_us.saturating_add(tx.gc_us);
                entry.weighted_count += w;
                entry.weighted_duration_us += (tx.duration_us as f64) * w;
                entry.weighted_db_us += (tx.db_us as f64) * w;
                entry.weighted_view_us += (tx.view_us as f64) * w;
                entry.weighted_cache_us += (tx.cache_us as f64) * w;
                entry.weighted_http_us += (tx.http_us as f64) * w;
                entry.weighted_app_us += (tx.app_us as f64) * w;
                entry.weighted_allocations += (tx.allocations as f64) * w;
                entry.weighted_gc_us += (tx.gc_us as f64) * w;
                entry.histogram.record_us_weighted(tx.duration_us, hist_w);
            }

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
                seg_acc.weighted_count += w;
                seg_acc.weighted_duration_us += (tx.duration_us as f64) * w;
                seg_acc.histogram.record_us_weighted(tx.duration_us, hist_w);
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
                                weighted_exec_count: 0.0,
                                weighted_tx_count: 0.0,
                                weighted_n_plus_one_tx_count: 0.0,
                                weighted_duration_us: 0.0,
                            });
                    entry.exec_count = entry.exec_count.saturating_add(sql.exec_count);
                    entry.tx_count = entry.tx_count.saturating_add(1);
                    entry.weighted_exec_count += (sql.exec_count as f64) * w;
                    entry.weighted_tx_count += w;
                    if sql.is_n_plus_one {
                        entry.n_plus_one_tx_count = entry.n_plus_one_tx_count.saturating_add(1);
                        entry.weighted_n_plus_one_tx_count += w;
                    }
                    entry.sum_duration_us =
                        entry.sum_duration_us.saturating_add(sql.sum_duration_us);
                    entry.weighted_duration_us += (sql.sum_duration_us as f64) * w;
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

            if let Some((reason, sample_weight)) = choose_sample_reason_and_weight(
                shared,
                project_id,
                &tx_name,
                bucket_minute,
                &tx,
                w,
                is_profiled,
            ) && let Ok(payload_zstd) = zstd::bulk::compress(&tx.raw_payload, 1)
                && let Ok(mut guard) = shared.traces.lock()
                && guard.len() < 512
            {
                guard.push(ApmTraceRecord {
                    event_id: tx.event_id,
                    project_id,
                    trace_id: tx.trace_id,
                    transaction_name: tx.transaction_name,
                    handler_name: tx.handler_name,
                    route_name: tx.route_name,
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
                    allocations_approximate: tx.allocations_approximate,
                    gc_us: tx.gc_us,
                    has_n_plus_one: tx.has_n_plus_one,
                    sample_reason: reason.to_owned(),
                    sample_weight,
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

fn choose_sample_reason_and_weight(
    shared: &SharedState,
    project_id: i64,
    tx_name: &str,
    bucket_minute: i64,
    tx: &ExtractedTransaction,
    client_weight: f64,
    is_profiled: bool,
) -> Option<(&'static str, f64)> {
    let outlier = if tx.is_error {
        Some(("error", (shared.config.max_exemplars_per_sec * 2) as u32))
    } else if tx.has_n_plus_one {
        Some(("n_plus_one", shared.config.max_exemplars_per_sec as u32))
    } else if !tx.allocations_approximate
        && shared.config.high_allocations_warn > 0
        && tx.allocations >= shared.config.high_allocations_warn
    {
        Some((
            "high_allocations",
            shared.config.max_exemplars_per_sec as u32,
        ))
    } else if is_profiled {
        Some(("profiled", (shared.config.max_exemplars_per_sec * 4) as u32))
    } else if tx.duration_us >= 250_000 {
        Some(("slow", shared.config.max_exemplars_per_sec as u32))
    } else {
        None
    };

    if let Some((reason, limit)) = outlier {
        return take_per_sec_slot(&shared.exemplar_window, limit)
            .then_some((reason, client_weight));
    }

    let mut st = shared
        .baseline_sampler
        .entry((project_id, tx_name.to_owned()))
        .or_default();
    if st.bucket_minute != bucket_minute {
        st.bucket_minute = bucket_minute;
        st.seen_baseline = 0;
        st.kept_baseline = 0;
        st.pending_weight = 0.0;
    }
    st.seen_baseline = st.seen_baseline.saturating_add(1);
    st.pending_weight += client_weight;

    let want_keep = st.seen_baseline <= 16 || (st.seen_baseline - 16).is_multiple_of(16);
    if !want_keep {
        return None;
    }

    let fair_pass = st.kept_baseline < 2
        || take_per_sec_slot(
            &shared.exemplar_window,
            shared.config.max_exemplars_per_sec as u32,
        );
    if fair_pass {
        let carried_weight = st.pending_weight.max(client_weight);
        st.pending_weight = 0.0;
        st.kept_baseline = st.kept_baseline.saturating_add(1);
        Some(("baseline", carried_weight))
    } else {
        None
    }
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
                handler_name: acc.handler_name,
                route_name: acc.route_name,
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
                approx_alloc_count: acc.approx_alloc_count,
                sum_gc_us: acc.sum_gc_us,
                weighted_count: acc.weighted_count,
                weighted_error_count: acc.weighted_error_count,
                weighted_n_plus_one_count: acc.weighted_n_plus_one_count,
                weighted_duration_us: acc.weighted_duration_us,
                weighted_db_us: acc.weighted_db_us,
                weighted_view_us: acc.weighted_view_us,
                weighted_cache_us: acc.weighted_cache_us,
                weighted_http_us: acc.weighted_http_us,
                weighted_app_us: acc.weighted_app_us,
                weighted_allocations: acc.weighted_allocations,
                weighted_gc_us: acc.weighted_gc_us,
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
                weighted_count: acc.weighted_count,
                weighted_duration_us: acc.weighted_duration_us,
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
                weighted_exec_count: acc.weighted_exec_count,
                weighted_tx_count: acc.weighted_tx_count,
                weighted_n_plus_one_tx_count: acc.weighted_n_plus_one_tx_count,
                weighted_duration_us: acc.weighted_duration_us,
            });
        }
    }

    let cur_min = now_millis().div_euclid(60_000);
    if shared.baseline_sampler.len() > shared.config.max_active_endpoints {
        shared.baseline_sampler.clear();
    } else {
        shared
            .baseline_sampler
            .retain(|_, st| st.bucket_minute + 2 >= cur_min);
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

const FORWARD_OUTBOX_MAX_BYTES: u64 = 64 * 1024 * 1024;
const FORWARD_OUTBOX_MAX_ATTEMPTS: u32 = 8;

struct ForwardWork {
    body: String,
    event_count: usize,
}

#[derive(Default)]
struct ForwarderCounters {
    forwarded: AtomicU64,
    retried: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
    pending: AtomicU64,
    pending_bytes: AtomicU64,
    rate_limited_until_ms: AtomicI64,
    in_failure_streak: AtomicBool,
}

impl ForwarderCounters {
    fn log_streak_failure(&self, detail: &str) {
        if !self.in_failure_streak.swap(true, Ordering::Relaxed) {
            eprintln!("error-forwarder delivery failed: {detail}");
        }
    }

    fn clear_streak(&self) {
        self.in_failure_streak.store(false, Ordering::Relaxed);
    }

    fn set_pending(&self, events: u64, bytes: u64) {
        self.pending.store(events, Ordering::Relaxed);
        self.pending_bytes.store(bytes, Ordering::Relaxed);
    }
}

pub(crate) fn parse_sentry_rate_limit_header(raw: &str) -> Option<u64> {
    let mut max_sec: Option<u64> = None;
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split(':');
        let Some(secs_str) = parts.next() else {
            continue;
        };
        let Ok(secs) = secs_str.trim().parse::<u64>() else {
            continue;
        };
        let cats = parts.next().unwrap_or("").trim();
        let applies = cats.is_empty()
            || cats.split(';').any(|cat| {
                let c = cat.trim().to_ascii_lowercase();
                c.is_empty() || c == "error" || c == "default"
            });
        if applies && secs > 0 {
            max_sec = Some(max_sec.map_or(secs, |m| m.max(secs)));
        }
    }
    max_sec.map(|s| s.saturating_mul(1000))
}

fn parse_retry_delay_ms(
    headers: &reqwest::header::HeaderMap,
    default_on_429_ms: Option<u64>,
) -> Option<u64> {
    if let Some(rl) = headers
        .get("x-sentry-rate-limits")
        .and_then(|v| v.to_str().ok())
        && let Some(ms) = parse_sentry_rate_limit_header(rl)
    {
        return Some(ms);
    }
    if let Some(ra) = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        && let Ok(secs) = ra.trim().parse::<u64>()
        && secs > 0
    {
        return Some(secs.saturating_mul(1000));
    }
    default_on_429_ms
}

fn build_forward_envelope_body(events: &[Value]) -> String {
    let mut body = String::from("{}\n");
    for ev in events {
        let line = ev.to_string();
        body.push_str(&format!(
            "{{\"type\":\"event\",\"length\":{}}}\n{}\n",
            line.len(),
            line
        ));
    }
    body
}

#[derive(Clone)]
pub struct ErrorForwarder {
    tx: tokio::sync::mpsc::Sender<ForwardWork>,
    counters: Arc<ForwarderCounters>,
}

impl ErrorForwarder {
    pub fn disabled_stats() -> Value {
        json!({
            "enabled": false,
            "forwarded": 0,
            "retried": 0,
            "failed": 0,
            "dropped": 0,
            "pending": 0,
            "pending_bytes": 0,
            "rate_limited": false,
        })
    }

    pub fn stats(&self) -> Value {
        let until_ms = self.counters.rate_limited_until_ms.load(Ordering::Relaxed);
        json!({
            "enabled": true,
            "forwarded": self.counters.forwarded.load(Ordering::Relaxed),
            "retried": self.counters.retried.load(Ordering::Relaxed),
            "failed": self.counters.failed.load(Ordering::Relaxed),
            "dropped": self.counters.dropped.load(Ordering::Relaxed),
            "pending": self.counters.pending.load(Ordering::Relaxed),
            "pending_bytes": self.counters.pending_bytes.load(Ordering::Relaxed),
            "rate_limited": now_millis() < until_ms,
        })
    }

    pub fn start(dsn_str: &str, store: Option<Store>) -> anyhow::Result<Self> {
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

        let counters = Arc::new(ForwarderCounters::default());
        let shared_store = if let Some(s) = store {
            let (ev, bytes) = s.forward_outbox_counts()?;
            counters.set_pending(ev, bytes);
            Some(Arc::new(Mutex::new(s)))
        } else {
            None
        };

        let (tx, mut rx) = tokio::sync::mpsc::channel::<ForwardWork>(512);
        let worker_counters = counters.clone();
        tokio::spawn(async move {
            let mut retry_tick = tokio::time::interval(Duration::from_millis(200));
            retry_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            loop {
                let mut incoming = Vec::new();
                tokio::select! {
                    maybe_work = rx.recv() => {
                        match maybe_work {
                            Some(first) => {
                                incoming.push(first);
                                while incoming.len() < 16 {
                                    match rx.try_recv() {
                                        Ok(w) => incoming.push(w),
                                        Err(_) => break,
                                    }
                                }
                            }
                            None => break,
                        }
                    }
                    _ = retry_tick.tick() => {}
                }

                if let Some(ref db) = shared_store {
                    if !incoming.is_empty() {
                        let c = worker_counters.clone();
                        let db_cl = db.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            if let Ok(mut guard) = db_cl.lock() {
                                let now = now_millis();
                                for w in incoming {
                                    match guard.forward_outbox_enqueue(
                                        &w.body,
                                        w.event_count,
                                        now,
                                        FORWARD_OUTBOX_MAX_BYTES,
                                    ) {
                                        Ok((true, ev, bytes)) => c.set_pending(ev, bytes),
                                        Ok((false, ev, bytes)) => {
                                            c.set_pending(ev, bytes);
                                            c.dropped
                                                .fetch_add(w.event_count as u64, Ordering::Relaxed);
                                            c.log_streak_failure("outbox capacity exceeded");
                                        }
                                        Err(e) => {
                                            c.dropped
                                                .fetch_add(w.event_count as u64, Ordering::Relaxed);
                                            c.log_streak_failure(&format!(
                                                "outbox enqueue failed: {e}"
                                            ));
                                        }
                                    }
                                }
                            }
                        })
                        .await;
                    }

                    let now = now_millis();
                    if now
                        < worker_counters
                            .rate_limited_until_ms
                            .load(Ordering::Relaxed)
                    {
                        continue;
                    }

                    let db_due = db.clone();
                    let due = tokio::task::spawn_blocking(move || {
                        db_due
                            .lock()
                            .ok()
                            .and_then(|g| g.forward_outbox_due(now, 8).ok())
                            .unwrap_or_default()
                    })
                    .await
                    .unwrap_or_default();

                    for row in due {
                        let attempt_now = now_millis();
                        if attempt_now
                            < worker_counters
                                .rate_limited_until_ms
                                .load(Ordering::Relaxed)
                        {
                            break;
                        }
                        let resp = client
                            .post(&target_url)
                            .header("content-type", "application/x-sentry-envelope")
                            .header("x-sentry-auth", &auth_header)
                            .body(row.payload)
                            .send()
                            .await;

                        match resp {
                            Ok(r) if r.status().is_success() => {
                                if let Some(ms) = parse_retry_delay_ms(r.headers(), None) {
                                    worker_counters
                                        .rate_limited_until_ms
                                        .fetch_max(now_millis() + ms as i64, Ordering::Relaxed);
                                }
                                let db_done = db.clone();
                                let row_id = row.id;
                                if let Ok(Ok((ev, bytes))) =
                                    tokio::task::spawn_blocking(move || {
                                        db_done
                                            .lock()
                                            .map_err(|_| anyhow::anyhow!("store mutex poisoned"))
                                            .and_then(|mut g| g.forward_outbox_complete(&[row_id]))
                                    })
                                    .await
                                {
                                    worker_counters.set_pending(ev, bytes);
                                }
                                worker_counters
                                    .forwarded
                                    .fetch_add(row.event_count, Ordering::Relaxed);
                                worker_counters.clear_streak();
                            }
                            Ok(r) if r.status() == reqwest::StatusCode::TOO_MANY_REQUESTS => {
                                let delay_ms = parse_retry_delay_ms(r.headers(), Some(60_000))
                                    .unwrap_or(60_000)
                                    .clamp(100, 300_000);
                                let until_ms = now_millis() + delay_ms as i64;
                                worker_counters
                                    .rate_limited_until_ms
                                    .fetch_max(until_ms, Ordering::Relaxed);
                                Self::handle_retryable_failure(
                                    db,
                                    &worker_counters,
                                    row.id,
                                    row.event_count,
                                    row.attempts,
                                    until_ms,
                                    "HTTP 429 rate limited",
                                )
                                .await;
                                break;
                            }
                            Ok(r)
                                if r.status().is_client_error()
                                    && r.status() != reqwest::StatusCode::REQUEST_TIMEOUT =>
                            {
                                let status_code = r.status().as_u16();
                                let db_done = db.clone();
                                let row_id = row.id;
                                if let Ok(Ok((ev, bytes))) =
                                    tokio::task::spawn_blocking(move || {
                                        db_done
                                            .lock()
                                            .map_err(|_| anyhow::anyhow!("store mutex poisoned"))
                                            .and_then(|mut g| g.forward_outbox_complete(&[row_id]))
                                    })
                                    .await
                                {
                                    worker_counters.set_pending(ev, bytes);
                                }
                                worker_counters
                                    .failed
                                    .fetch_add(row.event_count, Ordering::Relaxed);
                                worker_counters
                                    .dropped
                                    .fetch_add(row.event_count, Ordering::Relaxed);
                                worker_counters
                                    .log_streak_failure(&format!("permanent HTTP {status_code}"));
                            }
                            Ok(r) => {
                                let status_code = r.status().as_u16();
                                let backoff_ms = 250u64
                                    .saturating_mul(1u64 << row.attempts.min(8))
                                    .min(60_000);
                                Self::handle_retryable_failure(
                                    db,
                                    &worker_counters,
                                    row.id,
                                    row.event_count,
                                    row.attempts,
                                    now_millis() + backoff_ms as i64,
                                    &format!("upstream HTTP {status_code}"),
                                )
                                .await;
                            }
                            Err(err) => {
                                let backoff_ms = 250u64
                                    .saturating_mul(1u64 << row.attempts.min(8))
                                    .min(60_000);
                                Self::handle_retryable_failure(
                                    db,
                                    &worker_counters,
                                    row.id,
                                    row.event_count,
                                    row.attempts,
                                    now_millis() + backoff_ms as i64,
                                    &format!("transport error: {err}"),
                                )
                                .await;
                            }
                        }
                    }
                } else {
                    for w in incoming {
                        match client
                            .post(&target_url)
                            .header("content-type", "application/x-sentry-envelope")
                            .header("x-sentry-auth", &auth_header)
                            .body(w.body)
                            .send()
                            .await
                        {
                            Ok(r) if r.status().is_success() => {
                                worker_counters
                                    .forwarded
                                    .fetch_add(w.event_count as u64, Ordering::Relaxed);
                                worker_counters.clear_streak();
                            }
                            Ok(r) => {
                                worker_counters
                                    .failed
                                    .fetch_add(w.event_count as u64, Ordering::Relaxed);
                                worker_counters
                                    .dropped
                                    .fetch_add(w.event_count as u64, Ordering::Relaxed);
                                worker_counters
                                    .log_streak_failure(&format!("HTTP {}", r.status().as_u16()));
                            }
                            Err(err) => {
                                worker_counters
                                    .failed
                                    .fetch_add(w.event_count as u64, Ordering::Relaxed);
                                worker_counters
                                    .dropped
                                    .fetch_add(w.event_count as u64, Ordering::Relaxed);
                                worker_counters.log_streak_failure(&err.to_string());
                            }
                        }
                    }
                }
            }
        });

        Ok(Self { tx, counters })
    }

    async fn handle_retryable_failure(
        db: &Arc<Mutex<Store>>,
        counters: &Arc<ForwarderCounters>,
        row_id: i64,
        event_count: u64,
        attempts: u32,
        next_attempt_ms: i64,
        reason: &str,
    ) {
        counters.log_streak_failure(reason);
        let db_cl = db.clone();
        let next_attempts = attempts.saturating_add(1);
        let res = tokio::task::spawn_blocking(move || {
            db_cl
                .lock()
                .map_err(|_| anyhow::anyhow!("store mutex poisoned"))
                .and_then(|mut g| {
                    g.forward_outbox_reschedule_or_drop(
                        row_id,
                        next_attempts,
                        FORWARD_OUTBOX_MAX_ATTEMPTS,
                        next_attempt_ms,
                    )
                })
        })
        .await;
        match res {
            Ok(Ok((true, ev, bytes))) => {
                counters.set_pending(ev, bytes);
                counters.failed.fetch_add(event_count, Ordering::Relaxed);
                counters.dropped.fetch_add(event_count, Ordering::Relaxed);
            }
            Ok(Ok((false, ev, bytes))) => {
                counters.set_pending(ev, bytes);
                counters.retried.fetch_add(event_count, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn forward(&self, events: Vec<Value>) {
        if events.is_empty() {
            return;
        }
        let event_count = events.len();
        let body = build_forward_envelope_body(&events);
        if self.tx.try_send(ForwardWork { body, event_count }).is_err() {
            self.counters
                .dropped
                .fetch_add(event_count as u64, Ordering::Relaxed);
            self.counters
                .log_streak_failure("forwarder channel saturated or closed");
        }
    }
}

const MAX_BUFFERED_OTLP_TRACES: usize = 4096;
const MAX_BUFFERED_OTLP_SPANS: usize = 65536;
const MAX_SPANS_PER_BUFFERED_TRACE: usize = 1024;

type TraceBufferKey = (i64, String, String);

struct BufferedOtlpTrace {
    spans: Vec<OtlpSpan>,
    last_seen: Instant,
}

#[derive(Default)]
struct OtlpAssemblyState {
    traces: HashMap<TraceBufferKey, BufferedOtlpTrace>,
    total_spans: usize,
}

struct OtlpAssemblerInner {
    idle: Duration,
    apm: ApmAggregator,
    project_naming: Arc<DashMap<i64, oxi_ingest::EndpointNaming>>,
    state: Mutex<OtlpAssemblyState>,
}

#[derive(Clone)]
pub struct OtlpTraceAssembler {
    inner: Arc<OtlpAssemblerInner>,
}

impl OtlpTraceAssembler {
    pub fn start(
        idle: Duration,
        apm: ApmAggregator,
        project_naming: Arc<DashMap<i64, oxi_ingest::EndpointNaming>>,
    ) -> Self {
        let inner = Arc::new(OtlpAssemblerInner {
            idle,
            apm,
            project_naming,
            state: Mutex::new(OtlpAssemblyState::default()),
        });
        if !idle.is_zero() {
            let weak: Weak<OtlpAssemblerInner> = Arc::downgrade(&inner);
            let tick = (idle / 2).clamp(Duration::from_millis(20), Duration::from_millis(250));
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(tick);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    interval.tick().await;
                    let Some(strong) = weak.upgrade() else {
                        break;
                    };
                    Self::flush_expired(&strong);
                }
            });
        }
        Self { inner }
    }

    pub fn ingest_spans(&self, project_id: i64, spans: Vec<OtlpSpan>) -> Result<(), ApmOverload> {
        if spans.is_empty() {
            return Ok(());
        }
        if self.inner.idle.is_zero() {
            let naming = self
                .inner
                .project_naming
                .get(&project_id)
                .map(|v| *v)
                .unwrap_or_default();
            let mut txs = assemble_transactions(spans);
            for tx in &mut txs {
                tx.apply_endpoint_naming(naming);
            }
            return self.inner.apm.record_telemetry(
                project_id,
                txs,
                vec![],
                vec![],
                vec![],
                vec![],
            );
        }

        let mut grouped: HashMap<TraceBufferKey, Vec<OtlpSpan>> = HashMap::new();
        for span in spans {
            grouped
                .entry((project_id, span.service_name.clone(), span.trace_id.clone()))
                .or_default()
                .push(span);
        }

        let now = Instant::now();
        let mut ready: HashMap<i64, Vec<OtlpSpan>> = HashMap::new();
        {
            let mut state = self.inner.state.lock().expect("otlp assembler lock");
            for (key, incoming) in grouped {
                let (added, ready_now) = {
                    let entry =
                        state
                            .traces
                            .entry(key.clone())
                            .or_insert_with(|| BufferedOtlpTrace {
                                spans: Vec::new(),
                                last_seen: now,
                            });
                    entry.last_seen = now;
                    let prev_len = entry.spans.len();
                    for s in incoming {
                        if let Some(pos) = entry.spans.iter().position(|e| e.span_id == s.span_id) {
                            entry.spans[pos] = s;
                        } else {
                            entry.spans.push(s);
                        }
                    }
                    let added = entry.spans.len().saturating_sub(prev_len);
                    let ready_now = span_is_local_root_candidate(&entry.spans)
                        || entry.spans.len() >= MAX_SPANS_PER_BUFFERED_TRACE;
                    (added, ready_now)
                };
                state.total_spans += added;
                if ready_now && let Some(removed) = state.traces.remove(&key) {
                    state.total_spans = state.total_spans.saturating_sub(removed.spans.len());
                    ready.entry(key.0).or_default().extend(removed.spans);
                }
            }

            while state.traces.len() > MAX_BUFFERED_OTLP_TRACES
                || state.total_spans > MAX_BUFFERED_OTLP_SPANS
            {
                let Some(oldest_key) = state
                    .traces
                    .iter()
                    .min_by_key(|(_, v)| v.last_seen)
                    .map(|(k, _)| k.clone())
                else {
                    break;
                };
                if let Some(removed) = state.traces.remove(&oldest_key) {
                    state.total_spans = state.total_spans.saturating_sub(removed.spans.len());
                    ready.entry(oldest_key.0).or_default().extend(removed.spans);
                }
            }
        }

        for (pid, batch_spans) in ready {
            let naming = self
                .inner
                .project_naming
                .get(&pid)
                .map(|v| *v)
                .unwrap_or_default();
            let mut txs = assemble_transactions(batch_spans);
            for tx in &mut txs {
                tx.apply_endpoint_naming(naming);
            }
            self.inner
                .apm
                .record_telemetry(pid, txs, vec![], vec![], vec![], vec![])?;
        }
        Ok(())
    }

    fn flush_expired(inner: &OtlpAssemblerInner) {
        let now = Instant::now();
        let mut expired: HashMap<i64, Vec<OtlpSpan>> = HashMap::new();
        {
            let mut state = inner.state.lock().expect("otlp assembler lock");
            let keys: Vec<TraceBufferKey> = state
                .traces
                .iter()
                .filter(|(_, v)| now.duration_since(v.last_seen) >= inner.idle)
                .map(|(k, _)| k.clone())
                .collect();
            for key in keys {
                if let Some(removed) = state.traces.remove(&key) {
                    state.total_spans = state.total_spans.saturating_sub(removed.spans.len());
                    expired.entry(key.0).or_default().extend(removed.spans);
                }
            }
        }
        for (pid, spans) in expired {
            let naming = inner
                .project_naming
                .get(&pid)
                .map(|v| *v)
                .unwrap_or_default();
            let mut txs = assemble_transactions(spans);
            for tx in &mut txs {
                tx.apply_endpoint_naming(naming);
            }
            let _ = inner
                .apm
                .record_telemetry(pid, txs, vec![], vec![], vec![], vec![]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sentry_rate_limit_headers() {
        assert_eq!(
            parse_sentry_rate_limit_header("60:error:organization"),
            Some(60_000)
        );
        assert_eq!(
            parse_sentry_rate_limit_header("10:transaction:project, 25::organization"),
            Some(25_000)
        );
        assert_eq!(
            parse_sentry_rate_limit_header("30:transaction:project"),
            None
        );
    }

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
