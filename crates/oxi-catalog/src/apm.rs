//! SQLite v4 APM persistence, multi-project registry, rollup queries,
//! N+1 leaderboards & Performance Issues, Release Health, Cron Monitors,
//! Zstd exemplar trace retrieval, and retention pruning.

pub use crate::agg_trace::{
    AggregateTraceOptions, TraceNodeDetailQuery, validate_latency_range_param,
};
pub use crate::trends::LatencyTrendsQuery;

pub const HIGH_ALLOCATIONS_WARN: u64 = 10_000;
pub const HIGH_ALLOCATIONS_CRITICAL: u64 = 50_000;
use crate::{IssueAlert, Store, UpsertIssueParams, upsert_issue_row};
use anyhow::{Context, Result, ensure};
use oxi_ingest::apm::LatencyHistogram;
use rusqlite::{OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    io::Read,
};
use uuid::Uuid;

#[derive(Clone, Debug, Serialize)]
pub struct Project {
    pub id: i64,
    pub slug: String,
    pub name: String,
    pub ingest_key: String,
    pub created_at: i64,
    pub endpoint_naming: String,
}

#[derive(Clone, Debug)]
pub struct ApmRollupDelta {
    pub project_id: i64,
    pub environment: String,
    pub transaction_name: String,
    pub handler_name: Option<String>,
    pub route_name: Option<String>,
    pub op: String,
    pub platform: String,
    pub bucket_minute: i64,
    pub count: u64,
    pub error_count: u64,
    pub n_plus_one_count: u64,
    pub sum_duration_us: u64,
    pub sum_db_us: u64,
    pub sum_view_us: u64,
    pub sum_cache_us: u64,
    pub sum_http_us: u64,
    pub sum_app_us: u64,
    pub sum_allocations: u64,
    pub approx_alloc_count: u64,
    pub sum_gc_us: u64,
    pub weighted_count: f64,
    pub weighted_error_count: f64,
    pub weighted_n_plus_one_count: f64,
    pub weighted_duration_us: f64,
    pub weighted_db_us: f64,
    pub weighted_view_us: f64,
    pub weighted_cache_us: f64,
    pub weighted_http_us: f64,
    pub weighted_app_us: f64,
    pub weighted_allocations: f64,
    pub weighted_gc_us: f64,
    pub histogram: LatencyHistogram,
}

#[derive(Clone, Debug)]
pub struct ApmSqlRollupDelta {
    pub project_id: i64,
    pub environment: String,
    pub transaction_name: String,
    pub sql_fingerprint: String,
    pub bucket_minute: i64,
    pub sample_sql: String,
    pub source_location: Option<String>,
    pub call_stack_json: Option<String>,
    pub exec_count: u64,
    pub tx_count: u64,
    pub n_plus_one_tx_count: u64,
    pub sum_duration_us: u64,
    pub weighted_exec_count: f64,
    pub weighted_tx_count: f64,
    pub weighted_n_plus_one_tx_count: f64,
    pub weighted_duration_us: f64,
}

#[derive(Clone, Debug)]
pub struct ApmTraceRecord {
    pub event_id: String,
    pub project_id: i64,
    pub trace_id: Option<String>,
    pub transaction_name: String,
    pub handler_name: Option<String>,
    pub route_name: Option<String>,
    pub segment: String,
    pub environment: String,
    pub release_name: Option<String>,
    pub platform: String,
    pub op: String,
    pub status: String,
    pub timestamp_ms: i64,
    pub duration_us: u64,
    pub db_us: u64,
    pub view_us: u64,
    pub cache_us: u64,
    pub http_us: u64,
    pub app_us: u64,
    pub span_count: u32,
    pub allocations: u64,
    pub allocations_approximate: bool,
    pub gc_us: u64,
    pub has_n_plus_one: bool,
    pub sample_reason: String,
    pub sample_weight: f64,
    pub payload_zstd: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct ApmProfileRecord {
    pub profile_id: String,
    pub project_id: i64,
    pub transaction_id: Option<String>,
    pub trace_id: Option<String>,
    pub transaction_name: String,
    pub environment: String,
    pub release_name: Option<String>,
    pub platform: String,
    pub timestamp_ms: i64,
    pub duration_us: u64,
    pub sample_count: u32,
    pub top_function: Option<String>,
    pub payload_zstd: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct ClientReportDelta {
    pub project_id: i64,
    pub bucket_minute: i64,
    pub reason: String,
    pub category: String,
    pub quantity: u64,
}

#[derive(Clone, Debug)]
pub struct SessionRollupDelta {
    pub project_id: i64,
    pub environment: String,
    pub release_name: String,
    pub bucket_minute: i64,
    pub total_sessions: u64,
    pub errored_sessions: u64,
    pub crashed_sessions: u64,
    pub abnormal_sessions: u64,
}

#[derive(Clone, Debug)]
pub struct CheckInRecord {
    pub check_in_id: String,
    pub project_id: i64,
    pub monitor_slug: String,
    pub environment: String,
    pub release_name: Option<String>,
    pub status: String,
    pub duration_ms: Option<f64>,
    pub timestamp_ms: i64,
    pub schedule_type: Option<String>,
    pub schedule_value: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ApmSegmentRollupDelta {
    pub project_id: i64,
    pub environment: String,
    pub transaction_name: String,
    pub segment: String,
    pub bucket_minute: i64,
    pub count: u64,
    pub sum_duration_us: u64,
    pub weighted_count: f64,
    pub weighted_duration_us: f64,
    pub histogram: LatencyHistogram,
}

#[derive(Clone, Debug)]
pub struct DeployActivityDelta {
    pub project_id: i64,
    pub environment: String,
    pub release_name: String,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    pub tx_count: u64,
    pub error_count: u64,
}

#[derive(Clone, Debug)]
pub struct RecordDeployInput {
    pub project_id: i64,
    pub environment: String,
    pub release_name: String,
    pub deployed_at_ms: Option<i64>,
    pub git_sha: Option<String>,
    pub description: Option<String>,
}

#[derive(Clone, Debug)]
pub struct DeployListQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub since_ms: i64,
    pub until_ms: i64,
    pub limit: usize,
}

#[derive(Default, Debug)]
pub struct ApmFlushBatch {
    pub rollups: Vec<ApmRollupDelta>,
    pub segment_rollups: Vec<ApmSegmentRollupDelta>,
    pub sql_rollups: Vec<ApmSqlRollupDelta>,
    pub traces: Vec<ApmTraceRecord>,
    pub profiles: Vec<ApmProfileRecord>,
    pub deploys: Vec<DeployActivityDelta>,
    pub client_reports: Vec<ClientReportDelta>,
    pub sessions: Vec<SessionRollupDelta>,
    pub check_ins: Vec<CheckInRecord>,
    pub log_rollups: Vec<crate::logs::LogRollupDelta>,
    pub logs: Vec<crate::logs::LogEntry>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ApmFlushStats {
    pub rollups_written: usize,
    pub sql_rollups_written: usize,
    pub traces_written: usize,
    pub profiles_written: usize,
    pub sessions_written: usize,
    pub check_ins_written: usize,
    pub logs_written: usize,
    #[serde(skip)]
    pub alerts: Vec<IssueAlert>,
}

#[derive(Clone, Debug)]
pub struct EndpointListQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub op_class: String,
    pub since_ms: i64,
    pub until_ms: i64,
    pub sort: String,
    pub limit: usize,
}

#[derive(Clone, Debug)]
pub struct EndpointDetailQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub transaction_name: String,
    pub since_ms: i64,
    pub until_ms: i64,
}

impl Store {
    pub fn projects(&self) -> Result<Vec<Project>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, slug, name, ingest_key, created_at, endpoint_naming FROM projects ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(Project {
                id: r.get(0)?,
                slug: r.get(1)?,
                name: r.get(2)?,
                ingest_key: r.get(3)?,
                created_at: r.get(4)?,
                endpoint_naming: r.get(5)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn create_project(&mut self, slug: &str, name: &str) -> Result<Project> {
        self.create_project_with_naming(slug, name, None)
    }

    pub fn create_project_with_naming(
        &mut self,
        slug: &str,
        name: &str,
        endpoint_naming: Option<&str>,
    ) -> Result<Project> {
        ensure!(
            !slug.is_empty()
                && slug.len() <= 64
                && slug.bytes().all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || b == b'-'
                    || b == b'_'),
            "project slug must be 1..64 lowercase alphanumeric, '-' or '_' chars"
        );
        let naming = match endpoint_naming.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => oxi_ingest::EndpointNaming::parse(raw)
                .context("endpoint_naming must be 'handler' or 'route'")?,
            None => oxi_ingest::EndpointNaming::Handler,
        };
        let display_name = if name.trim().is_empty() {
            slug
        } else {
            name.trim()
        };
        let ingest_key = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        self.conn.execute(
            "INSERT INTO projects (slug, name, ingest_key, created_at, endpoint_naming) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![slug, display_name, ingest_key, now, naming.as_str()],
        )?;
        let id = self.conn.last_insert_rowid();
        Ok(Project {
            id,
            slug: slug.to_owned(),
            name: display_name.to_owned(),
            ingest_key,
            created_at: now,
            endpoint_naming: naming.as_str().to_owned(),
        })
    }

    pub fn update_project(
        &mut self,
        id_or_slug: &str,
        name: Option<&str>,
        endpoint_naming: Option<&str>,
    ) -> Result<Option<Project>> {
        let parsed_naming = endpoint_naming
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|raw| {
                oxi_ingest::EndpointNaming::parse(raw)
                    .context("endpoint_naming must be 'handler' or 'route'")
            })
            .transpose()?;
        let parsed_id = id_or_slug.trim().parse::<i64>().ok();
        let current = self
            .conn
            .query_row(
                "SELECT id, slug, name, ingest_key, created_at, endpoint_naming
                 FROM projects
                 WHERE (?1 IS NOT NULL AND id = ?1) OR slug = ?2
                 LIMIT 1",
                params![parsed_id, id_or_slug.trim()],
                |r| {
                    Ok(Project {
                        id: r.get(0)?,
                        slug: r.get(1)?,
                        name: r.get(2)?,
                        ingest_key: r.get(3)?,
                        created_at: r.get(4)?,
                        endpoint_naming: r.get(5)?,
                    })
                },
            )
            .optional()?;
        let Some(mut proj) = current else {
            return Ok(None);
        };
        if let Some(n) = name.map(str::trim).filter(|s| !s.is_empty()) {
            proj.name = n.to_owned();
        }
        if let Some(naming) = parsed_naming {
            proj.endpoint_naming = naming.as_str().to_owned();
        }
        self.conn.execute(
            "UPDATE projects SET name = ?1, endpoint_naming = ?2 WHERE id = ?3",
            params![proj.name, proj.endpoint_naming, proj.id],
        )?;
        Ok(Some(proj))
    }

    pub fn flush_apm_batch(&mut self, batch: &ApmFlushBatch) -> Result<ApmFlushStats> {
        if batch.rollups.is_empty()
            && batch.segment_rollups.is_empty()
            && batch.sql_rollups.is_empty()
            && batch.traces.is_empty()
            && batch.profiles.is_empty()
            && batch.deploys.is_empty()
            && batch.client_reports.is_empty()
            && batch.sessions.is_empty()
            && batch.check_ins.is_empty()
            && batch.log_rollups.is_empty()
            && batch.logs.is_empty()
        {
            return Ok(ApmFlushStats::default());
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        let mut alerts = Vec::new();
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        {
            let mut select_hist = tx.prepare_cached(
                "SELECT histogram FROM apm_rollups_1m
                 WHERE project_id=?1 AND environment=?2 AND transaction_name=?3 AND op=?4 AND bucket_minute=?5",
            )?;
            let mut upsert_rollup = tx.prepare_cached(
                "INSERT INTO apm_rollups_1m (
                    project_id, environment, transaction_name, op, platform, bucket_minute,
                    count, error_count, n_plus_one_count,
                    sum_duration_us, sum_db_us, sum_view_us, sum_cache_us, sum_http_us, sum_app_us,
                    sum_allocations, approx_alloc_count, sum_gc_us,
                    weighted_count, weighted_error_count, weighted_n_plus_one_count,
                    weighted_duration_us, weighted_db_us, weighted_view_us, weighted_cache_us,
                    weighted_http_us, weighted_app_us, weighted_allocations, weighted_gc_us,
                    handler_name, route_name, histogram
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18,
                          ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32)
                ON CONFLICT(project_id, environment, transaction_name, op, bucket_minute) DO UPDATE SET
                    platform = CASE WHEN apm_rollups_1m.platform = 'unknown' THEN excluded.platform ELSE apm_rollups_1m.platform END,
                    count = count + excluded.count,
                    error_count = error_count + excluded.error_count,
                    n_plus_one_count = n_plus_one_count + excluded.n_plus_one_count,
                    sum_duration_us = sum_duration_us + excluded.sum_duration_us,
                    sum_db_us = sum_db_us + excluded.sum_db_us,
                    sum_view_us = sum_view_us + excluded.sum_view_us,
                    sum_cache_us = sum_cache_us + excluded.sum_cache_us,
                    sum_http_us = sum_http_us + excluded.sum_http_us,
                    sum_app_us = sum_app_us + excluded.sum_app_us,
                    sum_allocations = sum_allocations + excluded.sum_allocations,
                    approx_alloc_count = approx_alloc_count + excluded.approx_alloc_count,
                    sum_gc_us = sum_gc_us + excluded.sum_gc_us,
                    weighted_count = weighted_count + excluded.weighted_count,
                    weighted_error_count = weighted_error_count + excluded.weighted_error_count,
                    weighted_n_plus_one_count = weighted_n_plus_one_count + excluded.weighted_n_plus_one_count,
                    weighted_duration_us = weighted_duration_us + excluded.weighted_duration_us,
                    weighted_db_us = weighted_db_us + excluded.weighted_db_us,
                    weighted_view_us = weighted_view_us + excluded.weighted_view_us,
                    weighted_cache_us = weighted_cache_us + excluded.weighted_cache_us,
                    weighted_http_us = weighted_http_us + excluded.weighted_http_us,
                    weighted_app_us = weighted_app_us + excluded.weighted_app_us,
                    weighted_allocations = weighted_allocations + excluded.weighted_allocations,
                    weighted_gc_us = weighted_gc_us + excluded.weighted_gc_us,
                    handler_name = COALESCE(apm_rollups_1m.handler_name, excluded.handler_name),
                    route_name = COALESCE(apm_rollups_1m.route_name, excluded.route_name),
                    histogram = excluded.histogram",
            )?;
            for r in &batch.rollups {
                let existing: Option<Vec<u8>> = select_hist
                    .query_row(
                        params![
                            r.project_id,
                            r.environment,
                            r.transaction_name,
                            r.op,
                            r.bucket_minute
                        ],
                        |row| row.get(0),
                    )
                    .optional()?;
                let mut merged = r.histogram.clone();
                if let Some(bytes) = existing.as_deref()
                    && let Some(prev) = LatencyHistogram::from_bytes(bytes)
                {
                    merged.merge(&prev);
                }
                let hist_bytes = merged.to_bytes();
                let w_cnt = if r.weighted_count > 0.0 {
                    r.weighted_count
                } else {
                    r.count as f64
                };
                let w_err = if r.weighted_count > 0.0 {
                    r.weighted_error_count
                } else {
                    r.error_count as f64
                };
                let w_n1 = if r.weighted_count > 0.0 {
                    r.weighted_n_plus_one_count
                } else {
                    r.n_plus_one_count as f64
                };
                let w_dur = if r.weighted_count > 0.0 {
                    r.weighted_duration_us
                } else {
                    r.sum_duration_us as f64
                };
                let w_db = if r.weighted_count > 0.0 {
                    r.weighted_db_us
                } else {
                    r.sum_db_us as f64
                };
                let w_view = if r.weighted_count > 0.0 {
                    r.weighted_view_us
                } else {
                    r.sum_view_us as f64
                };
                let w_cache = if r.weighted_count > 0.0 {
                    r.weighted_cache_us
                } else {
                    r.sum_cache_us as f64
                };
                let w_http = if r.weighted_count > 0.0 {
                    r.weighted_http_us
                } else {
                    r.sum_http_us as f64
                };
                let w_app = if r.weighted_count > 0.0 {
                    r.weighted_app_us
                } else {
                    r.sum_app_us as f64
                };
                let w_alloc = if r.weighted_count > 0.0 {
                    r.weighted_allocations
                } else {
                    r.sum_allocations as f64
                };
                let w_gc = if r.weighted_count > 0.0 {
                    r.weighted_gc_us
                } else {
                    r.sum_gc_us as f64
                };
                upsert_rollup.execute(params![
                    r.project_id,
                    r.environment,
                    r.transaction_name,
                    r.op,
                    r.platform,
                    r.bucket_minute,
                    r.count as i64,
                    r.error_count as i64,
                    r.n_plus_one_count as i64,
                    r.sum_duration_us as i64,
                    r.sum_db_us as i64,
                    r.sum_view_us as i64,
                    r.sum_cache_us as i64,
                    r.sum_http_us as i64,
                    r.sum_app_us as i64,
                    r.sum_allocations as i64,
                    r.approx_alloc_count as i64,
                    r.sum_gc_us as i64,
                    w_cnt,
                    w_err,
                    w_n1,
                    w_dur,
                    w_db,
                    w_view,
                    w_cache,
                    w_http,
                    w_app,
                    w_alloc,
                    w_gc,
                    r.handler_name,
                    r.route_name,
                    hist_bytes.as_slice(),
                ])?;
                if r.count > 0 && r.approx_alloc_count < r.count && r.transaction_name != "<other>"
                {
                    let avg_allocs = r.sum_allocations / r.count;
                    if self.high_allocations_warn > 0 && avg_allocs >= self.high_allocations_warn {
                        let perf_id = blake3::hash(
                            format!("perf-alloc-v1:{}:{}", r.project_id, r.transaction_name)
                                .as_bytes(),
                        )
                        .to_hex()
                        .to_string();
                        let perf_title = format!("High Memory Allocations: {}", r.transaction_name);
                        let level = if self.high_allocations_critical > 0
                            && avg_allocs >= self.high_allocations_critical
                        {
                            "error"
                        } else {
                            "warning"
                        };
                        let latest_ev = batch
                            .traces
                            .iter()
                            .filter(|t| {
                                t.project_id == r.project_id
                                    && t.transaction_name == r.transaction_name
                            })
                            .max_by_key(|t| t.allocations)
                            .map(|t| t.event_id.as_str())
                            .unwrap_or("");
                        if let Some(alert) = upsert_issue_row(
                            &tx,
                            UpsertIssueParams {
                                id: &perf_id,
                                project_id: r.project_id,
                                category: "performance",
                                title: &perf_title,
                                level,
                                platform: &r.platform,
                                culprit: Some(r.transaction_name.as_str()),
                                delta_count: r.count as i64,
                                seen_at: now_ms,
                                latest_event_id: latest_ev,
                            },
                        )? {
                            alerts.push(alert);
                        }
                    }
                }
            }

            let mut select_seg_hist = tx.prepare_cached(
                "SELECT histogram FROM apm_segment_rollups_1m
                 WHERE project_id=?1 AND environment=?2 AND transaction_name=?3 AND segment=?4 AND bucket_minute=?5",
            )?;
            let mut upsert_seg_rollup = tx.prepare_cached(
                "INSERT INTO apm_segment_rollups_1m (
                    project_id, environment, transaction_name, segment, bucket_minute,
                    count, sum_duration_us, weighted_count, weighted_duration_us, histogram
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                ON CONFLICT(project_id, environment, transaction_name, segment, bucket_minute) DO UPDATE SET
                    count = count + excluded.count,
                    sum_duration_us = sum_duration_us + excluded.sum_duration_us,
                    weighted_count = weighted_count + excluded.weighted_count,
                    weighted_duration_us = weighted_duration_us + excluded.weighted_duration_us,
                    histogram = excluded.histogram",
            )?;
            for sr in &batch.segment_rollups {
                let existing: Option<Vec<u8>> = select_seg_hist
                    .query_row(
                        params![
                            sr.project_id,
                            sr.environment,
                            sr.transaction_name,
                            sr.segment,
                            sr.bucket_minute
                        ],
                        |row| row.get(0),
                    )
                    .optional()?;
                let mut merged = sr.histogram.clone();
                if let Some(bytes) = existing.as_deref()
                    && let Some(prev) = LatencyHistogram::from_bytes(bytes)
                {
                    merged.merge(&prev);
                }
                let hist_bytes = merged.to_bytes();
                let seg_w_cnt = if sr.weighted_count > 0.0 {
                    sr.weighted_count
                } else {
                    sr.count as f64
                };
                let seg_w_dur = if sr.weighted_count > 0.0 {
                    sr.weighted_duration_us
                } else {
                    sr.sum_duration_us as f64
                };
                upsert_seg_rollup.execute(params![
                    sr.project_id,
                    sr.environment,
                    sr.transaction_name,
                    sr.segment,
                    sr.bucket_minute,
                    sr.count as i64,
                    sr.sum_duration_us as i64,
                    seg_w_cnt,
                    seg_w_dur,
                    hist_bytes.as_slice(),
                ])?;
            }

            let mut upsert_sql = tx.prepare_cached(
                "INSERT INTO apm_sql_rollups_1m (
                    project_id, environment, transaction_name, sql_fingerprint, bucket_minute,
                    sample_sql, source_location, call_stack_json, exec_count, tx_count, n_plus_one_tx_count, sum_duration_us,
                    weighted_exec_count, weighted_tx_count, weighted_n_plus_one_tx_count, weighted_duration_us
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
                ON CONFLICT(project_id, environment, transaction_name, sql_fingerprint, bucket_minute) DO UPDATE SET
                    exec_count = exec_count + excluded.exec_count,
                    tx_count = tx_count + excluded.tx_count,
                    n_plus_one_tx_count = n_plus_one_tx_count + excluded.n_plus_one_tx_count,
                    sum_duration_us = sum_duration_us + excluded.sum_duration_us,
                    weighted_exec_count = weighted_exec_count + excluded.weighted_exec_count,
                    weighted_tx_count = weighted_tx_count + excluded.weighted_tx_count,
                    weighted_n_plus_one_tx_count = weighted_n_plus_one_tx_count + excluded.weighted_n_plus_one_tx_count,
                    weighted_duration_us = weighted_duration_us + excluded.weighted_duration_us,
                    source_location = COALESCE(apm_sql_rollups_1m.source_location, excluded.source_location),
                    call_stack_json = COALESCE(excluded.call_stack_json, apm_sql_rollups_1m.call_stack_json)",
            )?;
            for s in &batch.sql_rollups {
                let w_tx = if s.weighted_tx_count > 0.0 {
                    s.weighted_tx_count
                } else {
                    s.tx_count as f64
                };
                let w_exec = if s.weighted_tx_count > 0.0 {
                    s.weighted_exec_count
                } else {
                    s.exec_count as f64
                };
                let w_n1 = if s.weighted_tx_count > 0.0 {
                    s.weighted_n_plus_one_tx_count
                } else {
                    s.n_plus_one_tx_count as f64
                };
                let w_dur = if s.weighted_tx_count > 0.0 {
                    s.weighted_duration_us
                } else {
                    s.sum_duration_us as f64
                };
                upsert_sql.execute(params![
                    s.project_id,
                    s.environment,
                    s.transaction_name,
                    s.sql_fingerprint,
                    s.bucket_minute,
                    s.sample_sql,
                    s.source_location,
                    s.call_stack_json,
                    s.exec_count as i64,
                    s.tx_count as i64,
                    s.n_plus_one_tx_count as i64,
                    s.sum_duration_us as i64,
                    w_exec,
                    w_tx,
                    w_n1,
                    w_dur,
                ])?;
                if s.n_plus_one_tx_count > 0 {
                    let perf_id = blake3::hash(
                        format!(
                            "perf-n1-v1:{}:{}:{}",
                            s.project_id, s.transaction_name, s.sql_fingerprint
                        )
                        .as_bytes(),
                    )
                    .to_hex()
                    .to_string();
                    let short_sql: String = s.sample_sql.chars().take(180).collect();
                    let perf_title = format!("N+1 DB Query: {short_sql}");
                    let matching_trace = batch
                        .traces
                        .iter()
                        .find(|t| {
                            t.project_id == s.project_id
                                && t.transaction_name == s.transaction_name
                                && t.has_n_plus_one
                        })
                        .or_else(|| {
                            batch.traces.iter().find(|t| {
                                t.project_id == s.project_id
                                    && t.transaction_name == s.transaction_name
                            })
                        });
                    let platform = batch
                        .rollups
                        .iter()
                        .find(|r| {
                            r.project_id == s.project_id && r.transaction_name == s.transaction_name
                        })
                        .map(|r| r.platform.as_str())
                        .or_else(|| matching_trace.map(|t| t.platform.as_str()))
                        .unwrap_or("unknown");
                    let latest_ev = matching_trace.map(|t| t.event_id.as_str()).unwrap_or("");
                    if let Some(alert) = upsert_issue_row(
                        &tx,
                        UpsertIssueParams {
                            id: &perf_id,
                            project_id: s.project_id,
                            category: "performance",
                            title: &perf_title,
                            level: "warning",
                            platform,
                            culprit: Some(s.transaction_name.as_str()),
                            delta_count: s.n_plus_one_tx_count as i64,
                            seen_at: now_ms,
                            latest_event_id: latest_ev,
                        },
                    )? {
                        alerts.push(alert);
                    }
                }
            }

            let mut insert_trace = tx.prepare_cached(
                "INSERT OR IGNORE INTO apm_traces (
                    event_id, project_id, trace_id, transaction_name, handler_name, route_name, segment, environment, release_name,
                    platform, op, status, timestamp_ms, duration_us, db_us, view_us, cache_us, http_us,
                    app_us, span_count, allocations, allocations_approximate, gc_us, has_n_plus_one, sample_reason, sample_weight, payload_zstd
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27)",
            )?;
            for t in &batch.traces {
                let seg = if t.segment.trim().is_empty() {
                    "ok"
                } else {
                    t.segment.as_str()
                };
                let sw = if t.sample_weight.is_finite() && t.sample_weight > 0.0 {
                    t.sample_weight
                } else {
                    1.0
                };
                insert_trace.execute(params![
                    t.event_id,
                    t.project_id,
                    t.trace_id,
                    t.transaction_name,
                    t.handler_name,
                    t.route_name,
                    seg,
                    t.environment,
                    t.release_name,
                    t.platform,
                    t.op,
                    t.status,
                    t.timestamp_ms,
                    t.duration_us as i64,
                    t.db_us as i64,
                    t.view_us as i64,
                    t.cache_us as i64,
                    t.http_us as i64,
                    t.app_us as i64,
                    i64::from(t.span_count),
                    t.allocations as i64,
                    i64::from(t.allocations_approximate),
                    t.gc_us as i64,
                    i64::from(t.has_n_plus_one),
                    t.sample_reason,
                    sw,
                    t.payload_zstd.as_slice(),
                ])?;
            }

            let mut upsert_deploy = tx.prepare_cached(
                "INSERT INTO apm_deploys (
                    project_id, environment, release_name, first_seen_ms, last_seen_ms,
                    deployed_at_ms, git_sha, source, tx_count, error_count
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'auto', ?8, ?9)
                ON CONFLICT(project_id, environment, release_name) DO UPDATE SET
                    first_seen_ms = MIN(apm_deploys.first_seen_ms, excluded.first_seen_ms),
                    last_seen_ms = MAX(apm_deploys.last_seen_ms, excluded.last_seen_ms),
                    deployed_at_ms = CASE
                        WHEN apm_deploys.source = 'api' THEN apm_deploys.deployed_at_ms
                        ELSE MIN(apm_deploys.deployed_at_ms, excluded.first_seen_ms)
                    END,
                    git_sha = COALESCE(apm_deploys.git_sha, excluded.git_sha),
                    tx_count = apm_deploys.tx_count + excluded.tx_count,
                    error_count = apm_deploys.error_count + excluded.error_count",
            )?;
            for d in &batch.deploys {
                let rel = d.release_name.trim();
                if rel.is_empty() {
                    continue;
                }
                let sha = infer_git_sha_from_release(rel);
                upsert_deploy.execute(params![
                    d.project_id,
                    d.environment,
                    rel,
                    d.first_seen_ms,
                    d.last_seen_ms,
                    d.first_seen_ms,
                    sha,
                    d.tx_count as i64,
                    d.error_count as i64,
                ])?;
            }

            let mut insert_profile = tx.prepare_cached(
                "INSERT OR IGNORE INTO apm_profiles (
                    profile_id, project_id, transaction_id, trace_id, transaction_name,
                    environment, release_name, platform, timestamp_ms, duration_us,
                    sample_count, top_function, payload_zstd
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            )?;
            for p in &batch.profiles {
                insert_profile.execute(params![
                    p.profile_id,
                    p.project_id,
                    p.transaction_id,
                    p.trace_id,
                    p.transaction_name,
                    p.environment,
                    p.release_name,
                    p.platform,
                    p.timestamp_ms,
                    p.duration_us as i64,
                    i64::from(p.sample_count),
                    p.top_function,
                    p.payload_zstd.as_slice(),
                ])?;
            }

            let mut upsert_report = tx.prepare_cached(
                "INSERT INTO client_reports_1m (project_id, bucket_minute, reason, category, quantity)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(project_id, bucket_minute, reason, category) DO UPDATE SET
                    quantity = quantity + excluded.quantity",
            )?;
            for c in &batch.client_reports {
                upsert_report.execute(params![
                    c.project_id,
                    c.bucket_minute,
                    c.reason,
                    c.category,
                    c.quantity as i64,
                ])?;
            }

            let mut upsert_session = tx.prepare_cached(
                "INSERT INTO release_health_1m (
                    project_id, environment, release_name, bucket_minute,
                    total_sessions, errored_sessions, crashed_sessions, abnormal_sessions
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT(project_id, environment, release_name, bucket_minute) DO UPDATE SET
                    total_sessions = total_sessions + excluded.total_sessions,
                    errored_sessions = errored_sessions + excluded.errored_sessions,
                    crashed_sessions = crashed_sessions + excluded.crashed_sessions,
                    abnormal_sessions = abnormal_sessions + excluded.abnormal_sessions",
            )?;
            for s in &batch.sessions {
                upsert_session.execute(params![
                    s.project_id,
                    s.environment,
                    s.release_name,
                    s.bucket_minute,
                    s.total_sessions as i64,
                    s.errored_sessions as i64,
                    s.crashed_sessions as i64,
                    s.abnormal_sessions as i64,
                ])?;
            }

            let mut insert_checkin = tx.prepare_cached(
                "INSERT OR REPLACE INTO cron_checkins (
                    check_in_id, project_id, monitor_slug, environment, release_name,
                    status, duration_ms, timestamp_ms
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            )?;
            let mut upsert_monitor = tx.prepare_cached(
                "INSERT INTO cron_monitors (
                    project_id, monitor_slug, environment, schedule_type, schedule_value,
                    last_status, last_checkin_ms, last_duration_ms, ok_count, error_count
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                ON CONFLICT(project_id, monitor_slug, environment) DO UPDATE SET
                    schedule_type = COALESCE(excluded.schedule_type, cron_monitors.schedule_type),
                    schedule_value = COALESCE(excluded.schedule_value, cron_monitors.schedule_value),
                    last_status = CASE WHEN excluded.last_checkin_ms >= cron_monitors.last_checkin_ms THEN excluded.last_status ELSE cron_monitors.last_status END,
                    last_checkin_ms = MAX(cron_monitors.last_checkin_ms, excluded.last_checkin_ms),
                    last_duration_ms = CASE WHEN excluded.last_duration_ms IS NOT NULL THEN excluded.last_duration_ms ELSE cron_monitors.last_duration_ms END,
                    ok_count = cron_monitors.ok_count + excluded.ok_count,
                    error_count = cron_monitors.error_count + excluded.error_count",
            )?;
            for ci in &batch.check_ins {
                insert_checkin.execute(params![
                    ci.check_in_id,
                    ci.project_id,
                    ci.monitor_slug,
                    ci.environment,
                    ci.release_name,
                    ci.status,
                    ci.duration_ms,
                    ci.timestamp_ms,
                ])?;
                let ok_delta = i64::from(ci.status == "ok");
                let err_delta =
                    i64::from(matches!(ci.status.as_str(), "error" | "missed" | "timeout"));
                upsert_monitor.execute(params![
                    ci.project_id,
                    ci.monitor_slug,
                    ci.environment,
                    ci.schedule_type,
                    ci.schedule_value,
                    ci.status,
                    ci.timestamp_ms,
                    ci.duration_ms,
                    ok_delta,
                    err_delta,
                ])?;
            }
            crate::logs::write_log_deltas(&tx, &batch.log_rollups, &batch.logs)?;
        }
        tx.commit()?;
        Ok(ApmFlushStats {
            rollups_written: batch.rollups.len(),
            sql_rollups_written: batch.sql_rollups.len(),
            traces_written: batch.traces.len(),
            profiles_written: batch.profiles.len(),
            sessions_written: batch.sessions.len(),
            check_ins_written: batch.check_ins.len(),
            logs_written: batch.logs.len(),
            alerts,
        })
    }

    pub fn prune_apm(
        &mut self,
        trace_before_ms: i64,
        rollup_before_minute: i64,
        max_rows: usize,
    ) -> Result<Value> {
        let limit = max_rows.clamp(1, 50_000) as i64;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let deleted_traces = tx.execute(
            "DELETE FROM apm_traces WHERE rowid IN (SELECT rowid FROM apm_traces WHERE timestamp_ms < ?1 LIMIT ?2)",
            params![trace_before_ms, limit],
        )?;
        let deleted_profiles = tx.execute(
            "DELETE FROM apm_profiles WHERE rowid IN (SELECT rowid FROM apm_profiles WHERE timestamp_ms < ?1 LIMIT ?2)",
            params![trace_before_ms, limit],
        )?;
        let deleted_rollups = tx.execute(
            "DELETE FROM apm_rollups_1m WHERE rowid IN (SELECT rowid FROM apm_rollups_1m WHERE bucket_minute < ?1 LIMIT ?2)",
            params![rollup_before_minute, limit],
        )?;
        let deleted_seg_rollups = tx.execute(
            "DELETE FROM apm_segment_rollups_1m WHERE rowid IN (SELECT rowid FROM apm_segment_rollups_1m WHERE bucket_minute < ?1 LIMIT ?2)",
            params![rollup_before_minute, limit],
        )?;
        let deleted_sql = tx.execute(
            "DELETE FROM apm_sql_rollups_1m WHERE rowid IN (SELECT rowid FROM apm_sql_rollups_1m WHERE bucket_minute < ?1 LIMIT ?2)",
            params![rollup_before_minute, limit],
        )?;
        let deleted_sessions = tx.execute(
            "DELETE FROM release_health_1m WHERE rowid IN (SELECT rowid FROM release_health_1m WHERE bucket_minute < ?1 LIMIT ?2)",
            params![rollup_before_minute, limit],
        )?;
        let deleted_checkins = tx.execute(
            "DELETE FROM cron_checkins WHERE rowid IN (SELECT rowid FROM cron_checkins WHERE timestamp_ms < ?1 LIMIT ?2)",
            params![trace_before_ms, limit],
        )?;
        let deleted_logs = tx.execute(
            "DELETE FROM logs WHERE rowid IN (SELECT rowid FROM logs WHERE timestamp_ms < ?1 LIMIT ?2)",
            params![trace_before_ms, limit],
        )?;
        let deleted_log_rollups = tx.execute(
            "DELETE FROM log_rollups_1m WHERE rowid IN (SELECT rowid FROM log_rollups_1m WHERE bucket_minute < ?1 LIMIT ?2)",
            params![rollup_before_minute, limit],
        )?;
        let rollup_before_ms = rollup_before_minute.saturating_mul(60_000);
        let deleted_deploys = tx.execute(
            "DELETE FROM apm_deploys WHERE rowid IN (SELECT rowid FROM apm_deploys WHERE last_seen_ms < ?1 AND deployed_at_ms < ?1 LIMIT ?2)",
            params![rollup_before_ms, limit],
        )?;
        tx.commit()?;
        Ok(json!({
            "deleted_traces": deleted_traces,
            "deleted_profiles": deleted_profiles,
            "deleted_rollups": deleted_rollups,
            "deleted_segment_rollups": deleted_seg_rollups,
            "deleted_sql_rollups": deleted_sql,
            "deleted_sessions": deleted_sessions,
            "deleted_checkins": deleted_checkins,
            "deleted_logs": deleted_logs,
            "deleted_log_rollups": deleted_log_rollups,
            "deleted_deploys": deleted_deploys,
        }))
    }

    pub fn apm_endpoints(&self, q: &EndpointListQuery) -> Result<Value> {
        let since_min = q.since_ms.div_euclid(60_000);
        let until_min = q.until_ms.div_euclid(60_000);
        let window_minutes = ((until_min - since_min + 1).max(1)) as f64;
        let limit = q.limit.clamp(1, 100);

        let mut stmt = self.conn.prepare(
            "SELECT transaction_name, op, platform, handler_name, route_name,
                    count, error_count, n_plus_one_count,
                    sum_duration_us, sum_db_us, sum_view_us, sum_cache_us, sum_http_us, sum_app_us,
                    sum_allocations, approx_alloc_count, sum_gc_us,
                    weighted_count, weighted_error_count, weighted_n_plus_one_count,
                    weighted_duration_us, weighted_db_us, weighted_view_us, weighted_cache_us,
                    weighted_http_us, weighted_app_us, weighted_allocations, weighted_gc_us,
                    histogram
             FROM apm_rollups_1m
             WHERE project_id = ?1 AND bucket_minute >= ?2 AND bucket_minute <= ?3
               AND (?4 IS NULL OR environment = ?4)",
        )?;
        let env_param = q.environment.as_deref();
        let mut rows = stmt.query(params![q.project_id, since_min, until_min, env_param])?;

        #[derive(Default)]
        struct Agg {
            platform: String,
            handler_name: Option<String>,
            route_name: Option<String>,
            count: u64,
            error_count: u64,
            n_plus_one_count: u64,
            approx_alloc_count: u64,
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
            hist: LatencyHistogram,
        }

        let mut grouped: HashMap<(String, String), Agg> = HashMap::new();
        let mut grand_total_weighted_us: f64 = 0.0;

        while let Some(row) = rows.next()? {
            let tx_name: String = row.get(0)?;
            let op: String = row.get(1)?;
            if !matches_op_class(&op, &q.op_class) {
                continue;
            }
            let platform: String = row.get(2)?;
            let handler_name: Option<String> = row.get(3)?;
            let route_name: Option<String> = row.get(4)?;
            let count = row.get::<_, i64>(5)?.max(0) as u64;
            let error_count = row.get::<_, i64>(6)?.max(0) as u64;
            let n_plus_one_count = row.get::<_, i64>(7)?.max(0) as u64;
            let sum_duration_us = row.get::<_, i64>(8)?.max(0) as u64;
            let sum_db_us = row.get::<_, i64>(9)?.max(0) as u64;
            let sum_view_us = row.get::<_, i64>(10)?.max(0) as u64;
            let sum_cache_us = row.get::<_, i64>(11)?.max(0) as u64;
            let sum_http_us = row.get::<_, i64>(12)?.max(0) as u64;
            let sum_app_us = row.get::<_, i64>(13)?.max(0) as u64;
            let sum_allocations = row.get::<_, i64>(14)?.max(0) as u64;
            let approx_alloc_count = row.get::<_, i64>(15)?.max(0) as u64;
            let sum_gc_us = row.get::<_, i64>(16)?.max(0) as u64;
            let raw_w_count = row.get::<_, f64>(17)?.max(0.0);
            let w_cnt = if raw_w_count > 0.0 {
                raw_w_count
            } else {
                count as f64
            };
            let w_err = eff_weight(
                row.get::<_, f64>(18)?.max(0.0),
                error_count as f64,
                raw_w_count,
            );
            let w_n1 = eff_weight(
                row.get::<_, f64>(19)?.max(0.0),
                n_plus_one_count as f64,
                raw_w_count,
            );
            let w_dur = eff_weight(
                row.get::<_, f64>(20)?.max(0.0),
                sum_duration_us as f64,
                raw_w_count,
            );
            let w_db = eff_weight(
                row.get::<_, f64>(21)?.max(0.0),
                sum_db_us as f64,
                raw_w_count,
            );
            let w_view = eff_weight(
                row.get::<_, f64>(22)?.max(0.0),
                sum_view_us as f64,
                raw_w_count,
            );
            let w_cache = eff_weight(
                row.get::<_, f64>(23)?.max(0.0),
                sum_cache_us as f64,
                raw_w_count,
            );
            let w_http = eff_weight(
                row.get::<_, f64>(24)?.max(0.0),
                sum_http_us as f64,
                raw_w_count,
            );
            let w_app = eff_weight(
                row.get::<_, f64>(25)?.max(0.0),
                sum_app_us as f64,
                raw_w_count,
            );
            let w_alloc = eff_weight(
                row.get::<_, f64>(26)?.max(0.0),
                sum_allocations as f64,
                raw_w_count,
            );
            let w_gc = eff_weight(
                row.get::<_, f64>(27)?.max(0.0),
                sum_gc_us as f64,
                raw_w_count,
            );
            let hist_blob: Vec<u8> = row.get(28)?;

            grand_total_weighted_us += w_dur;
            let entry = grouped.entry((tx_name, op)).or_default();
            if entry.platform.is_empty() || (entry.platform == "unknown" && platform != "unknown") {
                entry.platform = platform;
            }
            if entry.handler_name.is_none() {
                entry.handler_name = handler_name;
            }
            if entry.route_name.is_none() {
                entry.route_name = route_name;
            }
            entry.count = entry.count.saturating_add(count);
            entry.error_count = entry.error_count.saturating_add(error_count);
            entry.n_plus_one_count = entry.n_plus_one_count.saturating_add(n_plus_one_count);
            entry.approx_alloc_count = entry.approx_alloc_count.saturating_add(approx_alloc_count);
            entry.weighted_count += w_cnt;
            entry.weighted_error_count += w_err;
            entry.weighted_n_plus_one_count += w_n1;
            entry.weighted_duration_us += w_dur;
            entry.weighted_db_us += w_db;
            entry.weighted_view_us += w_view;
            entry.weighted_cache_us += w_cache;
            entry.weighted_http_us += w_http;
            entry.weighted_app_us += w_app;
            entry.weighted_allocations += w_alloc;
            entry.weighted_gc_us += w_gc;
            if let Some(h) = LatencyHistogram::from_bytes(&hist_blob) {
                entry.hist.merge(&h);
            }
        }

        let mut seg_map =
            self.load_segment_summaries(q.project_id, since_min, until_min, env_param, None)?;

        let mut total_count: u64 = 0;
        let mut total_estimated_count: u64 = 0;
        let mut items: Vec<(f64, Value)> = grouped
            .into_iter()
            .map(|((tx_name, op), agg)| {
                total_count = total_count.saturating_add(agg.count);
                let estimated_count = (agg.weighted_count.round() as u64).max(agg.count);
                total_estimated_count = total_estimated_count.saturating_add(estimated_count);
                let w_cnt = agg.weighted_count.max(agg.count.max(1) as f64);
                let rpm = round2(w_cnt / window_minutes);
                let sampled_rpm = round2(agg.count as f64 / window_minutes);
                let effective_sample_rate = if agg.weighted_count > 0.0 {
                    round4((agg.count as f64 / agg.weighted_count).clamp(0.0, 1.0))
                } else {
                    1.0
                };
                let p50_ms = agg.hist.quantile_ms(0.50);
                let p95_ms = agg.hist.quantile_ms(0.95);
                let p99_ms = agg.hist.quantile_ms(0.99);
                let mean_ms = round2((agg.weighted_duration_us / w_cnt) / 1000.0);
                let user_misery = round4(agg.hist.user_misery(1_200_000));
                let apdex = round4(agg.hist.apdex(300_000));
                let impact_score =
                    round2(rpm * p50_ms * (1.0 + (p95_ms / p50_ms.max(1.0)).max(1.0).ln()));
                let total_time_pct = if grand_total_weighted_us > 0.0 {
                    round2((agg.weighted_duration_us / grand_total_weighted_us) * 100.0)
                } else {
                    0.0
                };
                let error_rate = round4(agg.weighted_error_count / w_cnt);
                let n_plus_one_rate = round4(agg.weighted_n_plus_one_count / w_cnt);
                let avg_allocations = (agg.weighted_allocations / w_cnt).round() as u64;
                let allocations_approximate = agg.count > 0 && agg.approx_alloc_count >= agg.count;
                let avg_gc_ms = round2((agg.weighted_gc_us / w_cnt) / 1000.0);
                let high_allocations = !allocations_approximate
                    && self.high_allocations_warn > 0
                    && avg_allocations >= self.high_allocations_warn;
                let segments = seg_map.remove(&tx_name).unwrap_or_default();
                let sort_key = match q.sort.as_str() {
                    "rpm" | "count" => agg.weighted_count,
                    "p95" => p95_ms,
                    "p99" => p99_ms,
                    "errors" => agg.weighted_error_count,
                    "misery" | "user_misery" => user_misery,
                    "allocations" | "allocs" => avg_allocations as f64,
                    _ => impact_score,
                };
                let obj = json!({
                    "transaction": tx_name,
                    "handler": agg.handler_name,
                    "http_route": agg.route_name,
                    "op": op,
                    "platform": agg.platform,
                    "count": agg.count,
                    "estimated_count": estimated_count,
                    "effective_sample_rate": effective_sample_rate,
                    "rpm": rpm,
                    "sampled_rpm": sampled_rpm,
                    "error_count": agg.error_count,
                    "error_rate": error_rate,
                    "n_plus_one_count": agg.n_plus_one_count,
                    "n_plus_one_rate": n_plus_one_rate,
                    "p50_ms": p50_ms,
                    "p95_ms": p95_ms,
                    "p99_ms": p99_ms,
                    "mean_ms": mean_ms,
                    "impact_score": impact_score,
                    "user_misery": user_misery,
                    "apdex": apdex,
                    "total_time_pct": total_time_pct,
                    "avg_allocations": avg_allocations,
                    "allocations_approximate": allocations_approximate,
                    "avg_gc_ms": avg_gc_ms,
                    "high_allocations": high_allocations,
                    "segments": segments,
                    "breakdown_ms": {
                        "db": round2((agg.weighted_db_us / w_cnt) / 1000.0),
                        "view": round2((agg.weighted_view_us / w_cnt) / 1000.0),
                        "cache": round2((agg.weighted_cache_us / w_cnt) / 1000.0),
                        "http": round2((agg.weighted_http_us / w_cnt) / 1000.0),
                        "app": round2((agg.weighted_app_us / w_cnt) / 1000.0),
                        "gc": avg_gc_ms,
                    }
                });
                (sort_key, obj)
            })
            .collect();

        items.sort_by(|a, b| b.0.total_cmp(&a.0));
        items.truncate(limit);
        let items: Vec<Value> = items.into_iter().map(|(_, v)| v).collect();

        Ok(json!({
            "project_id": q.project_id,
            "since_ms": q.since_ms,
            "until_ms": q.until_ms,
            "total_count": total_count,
            "total_estimated_count": total_estimated_count,
            "items": items,
        }))
    }

    fn load_segment_summaries(
        &self,
        project_id: i64,
        since_min: i64,
        until_min: i64,
        environment: Option<&str>,
        transaction_filter: Option<&str>,
    ) -> Result<HashMap<String, Vec<Value>>> {
        #[derive(Default)]
        struct SegAgg {
            count: u64,
            weighted_count: f64,
            weighted_dur_us: f64,
            hist: LatencyHistogram,
        }
        let mut stmt = self.conn.prepare(
            "SELECT transaction_name, segment, count, sum_duration_us, weighted_count, weighted_duration_us, histogram
             FROM apm_segment_rollups_1m
             WHERE project_id = ?1 AND bucket_minute >= ?2 AND bucket_minute <= ?3
               AND (?4 IS NULL OR environment = ?4)
               AND (?5 IS NULL OR transaction_name = ?5)",
        )?;
        let mut rows = stmt.query(params![
            project_id,
            since_min,
            until_min,
            environment,
            transaction_filter
        ])?;
        let mut by_tx: HashMap<String, HashMap<String, SegAgg>> = HashMap::new();
        while let Some(row) = rows.next()? {
            let tx: String = row.get(0)?;
            let seg: String = row.get(1)?;
            let cnt = row.get::<_, i64>(2)?.max(0) as u64;
            let dur = row.get::<_, i64>(3)?.max(0) as u64;
            let raw_wc = row.get::<_, f64>(4)?.max(0.0);
            let wc = if raw_wc > 0.0 { raw_wc } else { cnt as f64 };
            let wd = eff_weight(row.get::<_, f64>(5)?.max(0.0), dur as f64, raw_wc);
            let hist_blob: Vec<u8> = row.get(6)?;
            let agg = by_tx.entry(tx).or_default().entry(seg).or_default();
            agg.count = agg.count.saturating_add(cnt);
            agg.weighted_count += wc;
            agg.weighted_dur_us += wd;
            if let Some(h) = LatencyHistogram::from_bytes(&hist_blob) {
                agg.hist.merge(&h);
            }
        }
        let mut out: HashMap<String, Vec<Value>> = HashMap::with_capacity(by_tx.len());
        for (tx, segs) in by_tx {
            let mut list: Vec<(f64, Value)> = segs
                .into_iter()
                .map(|(seg, agg)| {
                    let est_cnt = (agg.weighted_count.round() as u64).max(agg.count);
                    let w_c = agg.weighted_count.max(agg.count.max(1) as f64);
                    (
                        agg.weighted_count,
                        json!({
                            "segment": seg,
                            "count": agg.count,
                            "estimated_count": est_cnt,
                            "p50_ms": agg.hist.quantile_ms(0.50),
                            "p95_ms": agg.hist.quantile_ms(0.95),
                            "mean_ms": round2((agg.weighted_dur_us / w_c) / 1000.0),
                        }),
                    )
                })
                .collect();
            list.sort_by(|a, b| b.0.total_cmp(&a.0));
            out.insert(tx, list.into_iter().map(|(_, v)| v).collect());
        }
        Ok(out)
    }

    pub fn apm_endpoint_detail(&self, q: &EndpointDetailQuery) -> Result<Option<Value>> {
        self.apm_endpoint_detail_with_options(q, None, &AggregateTraceOptions::default())
    }

    pub fn apm_endpoint_detail_with_options(
        &self,
        q: &EndpointDetailQuery,
        segment: Option<&str>,
        trace_opts: &AggregateTraceOptions,
    ) -> Result<Option<Value>> {
        let (mut base_tx, inline_seg) =
            oxi_ingest::dialect::split_inline_segment(&q.transaction_name);
        let effective_segment = segment
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(inline_seg);
        let since_min = q.since_ms.div_euclid(60_000);
        let until_min = q.until_ms.div_euclid(60_000);
        let window_minutes = ((until_min - since_min + 1).max(1)) as f64;
        let env_param = q.environment.as_deref();

        if let Some(resolved) =
            self.resolve_transaction_alias(q.project_id, &base_tx, since_min, until_min, env_param)?
        {
            base_tx = resolved;
        }

        let mut stmt = self.conn.prepare(
            "SELECT bucket_minute, op, platform, handler_name, route_name,
                    count, error_count, n_plus_one_count,
                    sum_duration_us, sum_db_us, sum_view_us, sum_cache_us, sum_http_us, sum_app_us,
                    sum_allocations, approx_alloc_count, sum_gc_us,
                    weighted_count, weighted_error_count, weighted_n_plus_one_count,
                    weighted_duration_us, weighted_db_us, weighted_view_us, weighted_cache_us,
                    weighted_http_us, weighted_app_us, weighted_allocations, weighted_gc_us,
                    histogram
             FROM apm_rollups_1m
             WHERE project_id = ?1 AND transaction_name = ?2
               AND bucket_minute >= ?3 AND bucket_minute <= ?4
               AND (?5 IS NULL OR environment = ?5)
             ORDER BY bucket_minute ASC",
        )?;
        let mut rows = stmt.query(params![
            q.project_id,
            &base_tx,
            since_min,
            until_min,
            env_param
        ])?;

        let mut count = 0u64;
        let mut error_count = 0u64;
        let mut n_plus_one_count = 0u64;
        let mut approx_alloc_count = 0u64;
        let mut weighted_count = 0.0_f64;
        let mut weighted_error_count = 0.0_f64;
        let mut weighted_n_plus_one_count = 0.0_f64;
        let mut weighted_duration_us = 0.0_f64;
        let mut weighted_db_us = 0.0_f64;
        let mut weighted_view_us = 0.0_f64;
        let mut weighted_cache_us = 0.0_f64;
        let mut weighted_http_us = 0.0_f64;
        let mut weighted_app_us = 0.0_f64;
        let mut weighted_allocations = 0.0_f64;
        let mut weighted_gc_us = 0.0_f64;
        let mut op = String::from("http.server");
        let mut platform = String::from("unknown");
        let mut handler_name: Option<String> = None;
        let mut route_name: Option<String> = None;
        let mut total_hist = LatencyHistogram::default();

        #[derive(Default)]
        struct MinuteBucket {
            count: u64,
            error_count: u64,
            weighted_count: f64,
            weighted_error_count: f64,
            weighted_duration_us: f64,
            weighted_db_us: f64,
            weighted_view_us: f64,
            weighted_cache_us: f64,
            weighted_http_us: f64,
            weighted_app_us: f64,
            hist: LatencyHistogram,
        }
        let mut series: BTreeMap<i64, MinuteBucket> = BTreeMap::new();

        while let Some(row) = rows.next()? {
            let minute: i64 = row.get(0)?;
            op = row.get(1)?;
            let row_platform: String = row.get(2)?;
            if platform == "unknown" && row_platform != "unknown" {
                platform = row_platform;
            }
            if handler_name.is_none() {
                handler_name = row.get(3)?;
            }
            if route_name.is_none() {
                route_name = row.get(4)?;
            }
            let c = row.get::<_, i64>(5)?.max(0) as u64;
            let err = row.get::<_, i64>(6)?.max(0) as u64;
            let n1 = row.get::<_, i64>(7)?.max(0) as u64;
            let dur = row.get::<_, i64>(8)?.max(0) as u64;
            let db = row.get::<_, i64>(9)?.max(0) as u64;
            let view = row.get::<_, i64>(10)?.max(0) as u64;
            let cache = row.get::<_, i64>(11)?.max(0) as u64;
            let http = row.get::<_, i64>(12)?.max(0) as u64;
            let app = row.get::<_, i64>(13)?.max(0) as u64;
            let allocs = row.get::<_, i64>(14)?.max(0) as u64;
            let approx = row.get::<_, i64>(15)?.max(0) as u64;
            let gc = row.get::<_, i64>(16)?.max(0) as u64;
            let raw_wc = row.get::<_, f64>(17)?.max(0.0);
            let wc = if raw_wc > 0.0 { raw_wc } else { c as f64 };
            let werr = eff_weight(row.get::<_, f64>(18)?.max(0.0), err as f64, raw_wc);
            let wn1 = eff_weight(row.get::<_, f64>(19)?.max(0.0), n1 as f64, raw_wc);
            let wdur = eff_weight(row.get::<_, f64>(20)?.max(0.0), dur as f64, raw_wc);
            let wdb = eff_weight(row.get::<_, f64>(21)?.max(0.0), db as f64, raw_wc);
            let wview = eff_weight(row.get::<_, f64>(22)?.max(0.0), view as f64, raw_wc);
            let wcache = eff_weight(row.get::<_, f64>(23)?.max(0.0), cache as f64, raw_wc);
            let whttp = eff_weight(row.get::<_, f64>(24)?.max(0.0), http as f64, raw_wc);
            let wapp = eff_weight(row.get::<_, f64>(25)?.max(0.0), app as f64, raw_wc);
            let wallocs = eff_weight(row.get::<_, f64>(26)?.max(0.0), allocs as f64, raw_wc);
            let wgc = eff_weight(row.get::<_, f64>(27)?.max(0.0), gc as f64, raw_wc);
            let hist_blob: Vec<u8> = row.get(28)?;

            count += c;
            error_count += err;
            n_plus_one_count += n1;
            approx_alloc_count += approx;
            weighted_count += wc;
            weighted_error_count += werr;
            weighted_n_plus_one_count += wn1;
            weighted_duration_us += wdur;
            weighted_db_us += wdb;
            weighted_view_us += wview;
            weighted_cache_us += wcache;
            weighted_http_us += whttp;
            weighted_app_us += wapp;
            weighted_allocations += wallocs;
            weighted_gc_us += wgc;

            let m = series.entry(minute).or_default();
            m.count += c;
            m.error_count += err;
            m.weighted_count += wc;
            m.weighted_error_count += werr;
            m.weighted_duration_us += wdur;
            m.weighted_db_us += wdb;
            m.weighted_view_us += wview;
            m.weighted_cache_us += wcache;
            m.weighted_http_us += whttp;
            m.weighted_app_us += wapp;
            if let Some(h) = LatencyHistogram::from_bytes(&hist_blob) {
                total_hist.merge(&h);
                m.hist.merge(&h);
            }
        }

        if count == 0 {
            return Ok(None);
        }

        let timeseries: Vec<Value> = series
            .into_iter()
            .map(|(minute, m)| {
                let d = m.weighted_count.max(m.count.max(1) as f64);
                let est_c = (m.weighted_count.round() as u64).max(m.count);
                json!({
                    "timestamp_ms": minute * 60_000,
                    "count": m.count,
                    "estimated_count": est_c,
                    "error_count": m.error_count,
                    "estimated_error_count": (m.weighted_error_count.round() as u64).max(m.error_count),
                    "p50_ms": m.hist.quantile_ms(0.50),
                    "p95_ms": m.hist.quantile_ms(0.95),
                    "mean_ms": round2((m.weighted_duration_us / d) / 1000.0),
                    "breakdown_ms": {
                        "db": round2((m.weighted_db_us / d) / 1000.0),
                        "view": round2((m.weighted_view_us / d) / 1000.0),
                        "cache": round2((m.weighted_cache_us / d) / 1000.0),
                        "http": round2((m.weighted_http_us / d) / 1000.0),
                        "app": round2((m.weighted_app_us / d) / 1000.0),
                    }
                })
            })
            .collect();

        let mut sql_stmt = self.conn.prepare(
            "SELECT sql_fingerprint, sample_sql, MAX(source_location), MAX(call_stack_json),
                    SUM(exec_count), SUM(tx_count), SUM(n_plus_one_tx_count), SUM(sum_duration_us),
                    SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_exec_count ELSE exec_count END),
                    SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_tx_count ELSE tx_count END),
                    SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_duration_us ELSE sum_duration_us END)
             FROM apm_sql_rollups_1m
             WHERE project_id = ?1 AND transaction_name = ?2
               AND bucket_minute >= ?3 AND bucket_minute <= ?4
               AND (?5 IS NULL OR environment = ?5)
             GROUP BY sql_fingerprint
             ORDER BY SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_duration_us ELSE sum_duration_us END) DESC
             LIMIT 30",
        )?;
        let sql_queries = sql_stmt
            .query_map(
                params![q.project_id, &base_tx, since_min, until_min, env_param],
                |r| {
                    let source_location = r.get::<_, Option<String>>(2)?;
                    let call_stack_json = r.get::<_, Option<String>>(3)?;
                    let exec_count = r.get::<_, i64>(4)?.max(0) as u64;
                    let tx_count = r.get::<_, i64>(5)?.max(1) as u64;
                    let n1_tx = r.get::<_, i64>(6)?.max(0) as u64;
                    let w_exec = r.get::<_, f64>(8)?.max(exec_count as f64);
                    let w_tx = r.get::<_, f64>(9)?.max(tx_count as f64).max(1.0);
                    let w_dur_us = r.get::<_, f64>(10)?.max(0.0);
                    let call_stack =
                        parse_call_stack(call_stack_json.as_deref(), source_location.as_deref());
                    Ok(json!({
                        "sql_fingerprint": r.get::<_, String>(0)?,
                        "sample_sql": r.get::<_, String>(1)?,
                        "source_location": source_location,
                        "call_stack": call_stack,
                        "exec_count": exec_count,
                        "estimated_exec_count": (w_exec.round() as u64).max(exec_count),
                        "tx_count": tx_count,
                        "estimated_tx_count": (w_tx.round() as u64).max(tx_count),
                        "avg_calls_per_tx": round2(w_exec / w_tx),
                        "n_plus_one_tx_count": n1_tx,
                        "is_n_plus_one": n1_tx > 0,
                        "total_ms": round2(w_dur_us / 1000.0),
                        "avg_ms": round2((w_dur_us / w_exec.max(1.0)) / 1000.0),
                    }))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut trace_stmt = self.conn.prepare(
            "SELECT event_id, trace_id, status, segment, timestamp_ms, duration_us, db_us, view_us,
                    cache_us, http_us, app_us, span_count, allocations, allocations_approximate, gc_us, has_n_plus_one, sample_reason, sample_weight, release_name, platform,
                    EXISTS(
                        SELECT 1 FROM apm_profiles p
                        WHERE p.transaction_id = apm_traces.event_id
                           OR (apm_traces.trace_id IS NOT NULL AND p.trace_id = apm_traces.trace_id)
                    ) AS has_profile
             FROM apm_traces
             WHERE project_id = ?1 AND transaction_name = ?2
               AND timestamp_ms >= ?3 AND timestamp_ms <= ?4
               AND (?5 IS NULL OR environment = ?5)
               AND (?6 IS NULL OR segment = ?6)
             ORDER BY timestamp_ms DESC
             LIMIT 20",
        )?;
        let traces = trace_stmt
            .query_map(
                params![
                    q.project_id,
                    &base_tx,
                    q.since_ms,
                    q.until_ms,
                    env_param,
                    effective_segment.as_deref()
                ],
                |r| {
                    let sw = r.get::<_, f64>(17)?;
                    Ok(json!({
                        "event_id": r.get::<_, String>(0)?,
                        "trace_id": r.get::<_, Option<String>>(1)?,
                        "status": r.get::<_, String>(2)?,
                        "segment": r.get::<_, String>(3)?,
                        "timestamp_ms": r.get::<_, i64>(4)?,
                        "duration_ms": round2(r.get::<_, i64>(5)? as f64 / 1000.0),
                        "db_ms": round2(r.get::<_, i64>(6)? as f64 / 1000.0),
                        "view_ms": round2(r.get::<_, i64>(7)? as f64 / 1000.0),
                        "cache_ms": round2(r.get::<_, i64>(8)? as f64 / 1000.0),
                        "http_ms": round2(r.get::<_, i64>(9)? as f64 / 1000.0),
                        "app_ms": round2(r.get::<_, i64>(10)? as f64 / 1000.0),
                        "span_count": r.get::<_, i64>(11)?,
                        "allocations": r.get::<_, i64>(12)?.max(0) as u64,
                        "allocations_approximate": r.get::<_, i64>(13)? != 0,
                        "gc_ms": round2(r.get::<_, i64>(14)?.max(0) as f64 / 1000.0),
                        "has_n_plus_one": r.get::<_, i64>(15)? != 0,
                        "sample_reason": r.get::<_, String>(16)?,
                        "sample_weight": round2(if sw.is_finite() && sw > 0.0 { sw } else { 1.0 }),
                        "release": r.get::<_, Option<String>>(18)?,
                        "platform": r.get::<_, String>(19)?,
                        "has_profile": r.get::<_, i64>(20)? != 0,
                    }))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let (profile_count, top_functions) =
            self.endpoint_top_functions(q.project_id, &base_tx, q.since_ms, q.until_ms, env_param)?;

        let mut seg_map = self.load_segment_summaries(
            q.project_id,
            since_min,
            until_min,
            env_param,
            Some(&base_tx),
        )?;
        let segments = seg_map.remove(&base_tx).unwrap_or_default();
        let estimated_count = (weighted_count.round() as u64).max(count);
        let (pop_count, pop_est_count) = if let Some(seg_name) = effective_segment.as_deref() {
            segments
                .iter()
                .find(|s| s["segment"].as_str() == Some(seg_name))
                .map(|s| {
                    (
                        s["count"].as_u64().unwrap_or(0),
                        s["estimated_count"].as_u64().unwrap_or(0),
                    )
                })
                .unwrap_or((count, estimated_count))
        } else {
            (count, estimated_count)
        };
        let aggregate_trace = self.compute_aggregate_trace_with_population(
            q,
            &base_tx,
            effective_segment.as_deref(),
            trace_opts,
            (pop_count, pop_est_count),
        )?;

        let w_cnt = weighted_count.max(count.max(1) as f64);
        let rpm = round2(w_cnt / window_minutes);
        let sampled_rpm = round2(count as f64 / window_minutes);
        let effective_sample_rate = if weighted_count > 0.0 {
            round4((count as f64 / weighted_count).clamp(0.0, 1.0))
        } else {
            1.0
        };
        let p50_ms = total_hist.quantile_ms(0.50);
        let p95_ms = total_hist.quantile_ms(0.95);
        let p99_ms = total_hist.quantile_ms(0.99);
        let user_misery = round4(total_hist.user_misery(1_200_000));
        let apdex = round4(total_hist.apdex(300_000));
        let avg_allocations = (weighted_allocations / w_cnt).round() as u64;
        let allocations_approximate = count > 0 && approx_alloc_count >= count;
        let avg_gc_ms = round2((weighted_gc_us / w_cnt) / 1000.0);

        Ok(Some(json!({
            "project_id": q.project_id,
            "transaction": base_tx,
            "handler": handler_name,
            "http_route": route_name,
            "active_segment": effective_segment,
            "op": op,
            "platform": platform,
            "count": count,
            "estimated_count": estimated_count,
            "effective_sample_rate": effective_sample_rate,
            "rpm": rpm,
            "sampled_rpm": sampled_rpm,
            "error_count": error_count,
            "estimated_error_count": (weighted_error_count.round() as u64).max(error_count),
            "n_plus_one_count": n_plus_one_count,
            "estimated_n_plus_one_count": (weighted_n_plus_one_count.round() as u64).max(n_plus_one_count),
            "p50_ms": p50_ms,
            "p95_ms": p95_ms,
            "p99_ms": p99_ms,
            "mean_ms": round2((weighted_duration_us / w_cnt) / 1000.0),
            "user_misery": user_misery,
            "apdex": apdex,
            "avg_allocations": avg_allocations,
            "allocations_approximate": allocations_approximate,
            "avg_gc_ms": avg_gc_ms,
            "high_allocations": !allocations_approximate && self.high_allocations_warn > 0 && avg_allocations >= self.high_allocations_warn,
            "segments": segments,
            "breakdown_ms": {
                "db": round2((weighted_db_us / w_cnt) / 1000.0),
                "view": round2((weighted_view_us / w_cnt) / 1000.0),
                "cache": round2((weighted_cache_us / w_cnt) / 1000.0),
                "http": round2((weighted_http_us / w_cnt) / 1000.0),
                "app": round2((weighted_app_us / w_cnt) / 1000.0),
                "gc": avg_gc_ms,
            },
            "histogram": total_hist.distribution(),
            "timeseries": timeseries,
            "sql_queries": sql_queries,
            "traces": traces,
            "aggregate_trace": aggregate_trace,
            "profile_count": profile_count,
            "top_functions": top_functions,
        })))
    }

    pub(crate) fn resolve_transaction_alias(
        &self,
        project_id: i64,
        requested: &str,
        since_min: i64,
        until_min: i64,
        environment: Option<&str>,
    ) -> Result<Option<String>> {
        let exact: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM apm_rollups_1m
             WHERE project_id = ?1 AND transaction_name = ?2
               AND bucket_minute >= ?3 AND bucket_minute <= ?4
               AND (?5 IS NULL OR environment = ?5)",
            params![project_id, requested, since_min, until_min, environment],
            |r| r.get(0),
        )?;
        if exact > 0 {
            return Ok(None);
        }
        self.conn
            .query_row(
                "SELECT transaction_name FROM apm_rollups_1m
                 WHERE project_id = ?1
                   AND (handler_name = ?2 OR route_name = ?2)
                   AND bucket_minute >= ?3 AND bucket_minute <= ?4
                   AND (?5 IS NULL OR environment = ?5)
                 GROUP BY transaction_name
                 ORDER BY SUM(count) DESC
                 LIMIT 1",
                params![project_id, requested, since_min, until_min, environment],
                |r| r.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn apm_n_plus_one(
        &self,
        project_id: i64,
        environment: Option<&str>,
        since_ms: i64,
        until_ms: i64,
        limit: usize,
    ) -> Result<Value> {
        let since_min = since_ms.div_euclid(60_000);
        let until_min = until_ms.div_euclid(60_000);
        let limit = limit.clamp(1, 100);
        let mut stmt = self.conn.prepare(
            "SELECT transaction_name, sql_fingerprint, sample_sql, MAX(source_location), MAX(call_stack_json),
                    SUM(exec_count), SUM(tx_count), SUM(n_plus_one_tx_count), SUM(sum_duration_us),
                    SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_exec_count ELSE exec_count END),
                    SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_tx_count ELSE tx_count END),
                    SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_duration_us ELSE sum_duration_us END)
             FROM apm_sql_rollups_1m
             WHERE project_id = ?1 AND bucket_minute >= ?2 AND bucket_minute <= ?3
               AND (?4 IS NULL OR environment = ?4)
             GROUP BY transaction_name, sql_fingerprint
             HAVING SUM(n_plus_one_tx_count) > 0
             ORDER BY SUM(CASE WHEN weighted_tx_count > 0 THEN weighted_duration_us ELSE sum_duration_us END) DESC
             LIMIT ?5",
        )?;
        let items = stmt
            .query_map(
                params![project_id, since_min, until_min, environment, limit as i64],
                |r| {
                    let source_location = r.get::<_, Option<String>>(3)?;
                    let call_stack_json = r.get::<_, Option<String>>(4)?;
                    let exec_count = r.get::<_, i64>(5)?.max(0) as u64;
                    let tx_count = r.get::<_, i64>(6)?.max(1) as u64;
                    let n1_tx = r.get::<_, i64>(7)?.max(0) as u64;
                    let w_exec = r.get::<_, f64>(9)?.max(exec_count as f64);
                    let w_tx = r.get::<_, f64>(10)?.max(tx_count as f64).max(1.0);
                    let w_dur_us = r.get::<_, f64>(11)?.max(0.0);
                    let call_stack =
                        parse_call_stack(call_stack_json.as_deref(), source_location.as_deref());
                    Ok(json!({
                        "transaction": r.get::<_, String>(0)?,
                        "sql_fingerprint": r.get::<_, String>(1)?,
                        "sample_sql": r.get::<_, String>(2)?,
                        "source_location": source_location,
                        "call_stack": call_stack,
                        "exec_count": exec_count,
                        "estimated_exec_count": (w_exec.round() as u64).max(exec_count),
                        "tx_count": tx_count,
                        "estimated_tx_count": (w_tx.round() as u64).max(tx_count),
                        "avg_calls_per_tx": round2(w_exec / w_tx),
                        "n_plus_one_tx_count": n1_tx,
                        "total_ms": round2(w_dur_us / 1000.0),
                    }))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        Ok(json!({
            "project_id": project_id,
            "since_ms": since_ms,
            "until_ms": until_ms,
            "items": items,
        }))
    }

    pub fn apm_trace(&self, id: &str) -> Result<Option<Value>> {
        let row: Option<ApmTraceRecord> = self
            .conn
            .query_row(
                "SELECT event_id, project_id, trace_id, transaction_name, handler_name, route_name, segment, environment, release_name,
                        platform, op, status, timestamp_ms, duration_us, db_us, view_us, cache_us, http_us,
                        app_us, span_count, allocations, allocations_approximate, gc_us, has_n_plus_one, sample_reason, sample_weight, payload_zstd
                 FROM apm_traces
                 WHERE event_id = ?1 OR trace_id = ?1
                 ORDER BY timestamp_ms DESC
                 LIMIT 1",
                [id],
                |r| {
                    Ok(ApmTraceRecord {
                        event_id: r.get(0)?,
                        project_id: r.get(1)?,
                        trace_id: r.get(2)?,
                        transaction_name: r.get(3)?,
                        handler_name: r.get(4)?,
                        route_name: r.get(5)?,
                        segment: r.get(6)?,
                        environment: r.get(7)?,
                        release_name: r.get(8)?,
                        platform: r.get(9)?,
                        op: r.get(10)?,
                        status: r.get(11)?,
                        timestamp_ms: r.get(12)?,
                        duration_us: r.get::<_, i64>(13)?.max(0) as u64,
                        db_us: r.get::<_, i64>(14)?.max(0) as u64,
                        view_us: r.get::<_, i64>(15)?.max(0) as u64,
                        cache_us: r.get::<_, i64>(16)?.max(0) as u64,
                        http_us: r.get::<_, i64>(17)?.max(0) as u64,
                        app_us: r.get::<_, i64>(18)?.max(0) as u64,
                        span_count: r.get::<_, i64>(19)?.max(0) as u32,
                        allocations: r.get::<_, i64>(20)?.max(0) as u64,
                        allocations_approximate: r.get::<_, i64>(21)? != 0,
                        gc_us: r.get::<_, i64>(22)?.max(0) as u64,
                        has_n_plus_one: r.get::<_, i64>(23)? != 0,
                        sample_reason: r.get(24)?,
                        sample_weight: r.get(25)?,
                        payload_zstd: r.get(26)?,
                    })
                },
            )
            .optional()?;

        let Some(trace) = row else {
            return Ok(None);
        };

        let mut decoder = zstd::stream::read::Decoder::new(trace.payload_zstd.as_slice())
            .context("init zstd decoder")?;
        let mut raw_bytes = Vec::new();
        decoder
            .by_ref()
            .take((oxi_ingest::MAX_TRANSACTION + 1) as u64)
            .read_to_end(&mut raw_bytes)?;
        ensure!(
            raw_bytes.len() <= oxi_ingest::MAX_TRANSACTION,
            "stored trace exceeds max transaction size"
        );
        let payload: Value = serde_json::from_slice(&raw_bytes)?;

        let linked_errors = if let Some(tid) = trace.trace_id.as_deref() {
            let mut err_stmt = self.conn.prepare(
                "SELECT e.id, e.issue_id, i.title, e.received_at
                 FROM events e
                 JOIN issues i ON i.id = e.issue_id
                 WHERE e.trace_id = ?1
                 ORDER BY e.received_at DESC
                 LIMIT 20",
            )?;
            err_stmt
                .query_map([tid], |r| {
                    Ok(json!({
                        "event_id": r.get::<_, String>(0)?,
                        "issue_id": r.get::<_, String>(1)?,
                        "title": r.get::<_, String>(2)?,
                        "received_at": r.get::<_, i64>(3)?,
                    }))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
        } else {
            Vec::new()
        };

        let correlated_logs = if let Some(tid) = trace.trace_id.as_deref() {
            crate::logs::query_logs_for_trace(&self.conn, tid, 50)?
        } else {
            Vec::new()
        };

        let event_sequence = build_event_sequence(&payload);
        let profile = self.find_trace_profile(&trace.event_id, trace.trace_id.as_deref())?;

        Ok(Some(json!({
            "event_id": trace.event_id,
            "project_id": trace.project_id,
            "trace_id": trace.trace_id,
            "transaction": trace.transaction_name,
            "handler": trace.handler_name,
            "http_route": trace.route_name,
            "segment": trace.segment,
            "environment": trace.environment,
            "release": trace.release_name,
            "platform": trace.platform,
            "op": trace.op,
            "status": trace.status,
            "timestamp_ms": trace.timestamp_ms,
            "duration_ms": round2(trace.duration_us as f64 / 1000.0),
            "breakdown_ms": {
                "db": round2(trace.db_us as f64 / 1000.0),
                "view": round2(trace.view_us as f64 / 1000.0),
                "cache": round2(trace.cache_us as f64 / 1000.0),
                "http": round2(trace.http_us as f64 / 1000.0),
                "app": round2(trace.app_us as f64 / 1000.0),
                "gc": round2(trace.gc_us as f64 / 1000.0),
            },
            "span_count": trace.span_count,
            "allocations": trace.allocations,
            "allocations_approximate": trace.allocations_approximate,
            "gc_ms": round2(trace.gc_us as f64 / 1000.0),
            "has_n_plus_one": trace.has_n_plus_one,
            "sample_reason": trace.sample_reason,
            "sample_weight": round2(if trace.sample_weight.is_finite() && trace.sample_weight > 0.0 { trace.sample_weight } else { 1.0 }),
            "linked_errors": linked_errors,
            "correlated_logs": correlated_logs,
            "event_sequence": event_sequence,
            "profile": profile,
            "payload": payload,
        })))
    }

    fn find_trace_profile(
        &self,
        transaction_id: &str,
        trace_id: Option<&str>,
    ) -> Result<Option<Value>> {
        let blob: Option<Vec<u8>> = self
            .conn
            .query_row(
                "SELECT payload_zstd FROM apm_profiles
                 WHERE transaction_id = ?1
                    OR (?2 IS NOT NULL AND trace_id = ?2)
                 ORDER BY timestamp_ms DESC
                 LIMIT 1",
                params![transaction_id, trace_id],
                |r| r.get(0),
            )
            .optional()?;
        blob.as_deref().map(decompress_zstd_json).transpose()
    }

    fn endpoint_top_functions(
        &self,
        project_id: i64,
        transaction_name: &str,
        since_ms: i64,
        until_ms: i64,
        environment: Option<&str>,
    ) -> Result<(usize, Vec<Value>)> {
        let mut stmt = self.conn.prepare(
            "SELECT p.payload_zstd FROM apm_profiles p
             WHERE p.project_id = ?1
               AND (
                 p.transaction_name = ?2
                 OR EXISTS (
                   SELECT 1 FROM apm_traces t
                   WHERE t.project_id = p.project_id
                     AND t.transaction_name = ?2
                     AND (t.event_id = p.transaction_id OR (p.trace_id IS NOT NULL AND t.trace_id = p.trace_id))
                 )
               )
               AND p.timestamp_ms >= ?3 AND p.timestamp_ms <= ?4
               AND (?5 IS NULL OR p.environment = ?5)
             ORDER BY p.timestamp_ms DESC
             LIMIT 10",
        )?;
        let blobs: Vec<Vec<u8>> = stmt
            .query_map(
                params![
                    project_id,
                    transaction_name,
                    since_ms,
                    until_ms,
                    environment
                ],
                |r| r.get(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let profile_count = blobs.len();
        if blobs.is_empty() {
            return Ok((0, Vec::new()));
        }

        #[derive(Default)]
        struct FnAgg {
            module: Option<String>,
            filename: Option<String>,
            lineno: Option<i64>,
            in_app: bool,
            self_samples: u64,
            total_samples: u64,
            self_ms: f64,
            total_ms: f64,
        }
        let mut map: HashMap<(String, String, bool), FnAgg> = HashMap::new();
        let mut grand_samples = 0u64;

        for blob in &blobs {
            let Ok(v) = decompress_zstd_json(blob) else {
                continue;
            };
            grand_samples += v["sample_count"].as_u64().unwrap_or(0);
            if let Some(arr) = v["top_functions"].as_array() {
                for item in arr {
                    let Some(func) = item["function"].as_str() else {
                        continue;
                    };
                    let fname = item["filename"].as_str().unwrap_or("").to_owned();
                    let in_app = item["in_app"].as_bool().unwrap_or(false);
                    let entry = map
                        .entry((func.to_owned(), fname.clone(), in_app))
                        .or_insert_with(|| FnAgg {
                            module: item["module"].as_str().map(str::to_owned),
                            filename: (!fname.is_empty()).then_some(fname),
                            lineno: item["lineno"].as_i64(),
                            in_app,
                            ..Default::default()
                        });
                    entry.self_samples += item["self_samples"].as_u64().unwrap_or(0);
                    entry.total_samples += item["total_samples"].as_u64().unwrap_or(0);
                    entry.self_ms += item["self_ms"].as_f64().unwrap_or(0.0);
                    entry.total_ms += item["total_ms"].as_f64().unwrap_or(0.0);
                }
            }
        }

        let denom = grand_samples.max(1) as f64;
        let prof_n = profile_count.max(1) as f64;
        let mut rows: Vec<(String, FnAgg)> =
            map.into_iter().map(|((f, _, _), agg)| (f, agg)).collect();
        rows.sort_by(|a, b| {
            b.1.self_samples
                .cmp(&a.1.self_samples)
                .then_with(|| b.1.in_app.cmp(&a.1.in_app))
                .then_with(|| b.1.total_samples.cmp(&a.1.total_samples))
                .then_with(|| a.0.cmp(&b.0))
        });
        rows.truncate(20);
        let top_functions = rows
            .into_iter()
            .map(|(func, agg)| {
                json!({
                    "function": func,
                    "module": agg.module,
                    "filename": agg.filename,
                    "lineno": agg.lineno,
                    "in_app": agg.in_app,
                    "self_samples": agg.self_samples,
                    "total_samples": agg.total_samples,
                    "self_pct": round2((agg.self_samples as f64 / denom) * 100.0),
                    "total_pct": round2((agg.total_samples as f64 / denom) * 100.0),
                    "avg_self_ms": round2(agg.self_ms / prof_n),
                    "avg_total_ms": round2(agg.total_ms / prof_n),
                })
            })
            .collect();
        Ok((profile_count, top_functions))
    }

    pub fn release_health(
        &self,
        project_id: i64,
        environment: Option<&str>,
        since_ms: i64,
        until_ms: i64,
        limit: usize,
    ) -> Result<Value> {
        let since_min = since_ms.div_euclid(60_000);
        let until_min = until_ms.div_euclid(60_000);
        let limit = limit.clamp(1, 100) as i64;
        let mut stmt = self.conn.prepare(
            "SELECT release_name, environment,
                    SUM(total_sessions), SUM(errored_sessions), SUM(crashed_sessions), SUM(abnormal_sessions)
             FROM release_health_1m
             WHERE project_id = ?1 AND bucket_minute >= ?2 AND bucket_minute <= ?3
               AND (?4 IS NULL OR environment = ?4)
             GROUP BY release_name, environment
             ORDER BY SUM(total_sessions) DESC
             LIMIT ?5",
        )?;
        let items = stmt
            .query_map(
                params![project_id, since_min, until_min, environment, limit],
                |r| {
                    let total = r.get::<_, i64>(2)?.max(0) as u64;
                    let errored = r.get::<_, i64>(3)?.max(0) as u64;
                    let crashed = r.get::<_, i64>(4)?.max(0) as u64;
                    let abnormal = r.get::<_, i64>(5)?.max(0) as u64;
                    let crash_free_rate = if total > 0 {
                        round4((total.saturating_sub(crashed) as f64) / (total as f64))
                    } else {
                        1.0
                    };
                    Ok(json!({
                        "release": r.get::<_, String>(0)?,
                        "environment": r.get::<_, String>(1)?,
                        "total_sessions": total,
                        "errored_sessions": errored,
                        "crashed_sessions": crashed,
                        "abnormal_sessions": abnormal,
                        "crash_free_rate": crash_free_rate,
                    }))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({
            "project_id": project_id,
            "since_ms": since_ms,
            "until_ms": until_ms,
            "items": items,
        }))
    }

    pub fn cron_monitors(
        &self,
        project_id: i64,
        environment: Option<&str>,
        limit: usize,
    ) -> Result<Value> {
        let limit = limit.clamp(1, 100) as i64;
        let mut stmt = self.conn.prepare(
            "SELECT monitor_slug, environment, schedule_type, schedule_value,
                    last_status, last_checkin_ms, last_duration_ms, ok_count, error_count
             FROM cron_monitors
             WHERE project_id = ?1 AND (?2 IS NULL OR environment = ?2)
             ORDER BY last_checkin_ms DESC
             LIMIT ?3",
        )?;
        let items = stmt
            .query_map(params![project_id, environment, limit], |r| {
                Ok(json!({
                    "monitor_slug": r.get::<_, String>(0)?,
                    "environment": r.get::<_, String>(1)?,
                    "schedule_type": r.get::<_, Option<String>>(2)?,
                    "schedule_value": r.get::<_, Option<String>>(3)?,
                    "last_status": r.get::<_, String>(4)?,
                    "last_checkin_ms": r.get::<_, i64>(5)?,
                    "last_duration_ms": r.get::<_, Option<f64>>(6)?,
                    "ok_count": r.get::<_, i64>(7)?,
                    "error_count": r.get::<_, i64>(8)?,
                }))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({
            "project_id": project_id,
            "items": items,
        }))
    }

    pub fn record_deploy(&mut self, input: &RecordDeployInput) -> Result<Value> {
        let rel = input.release_name.trim();
        ensure!(
            !rel.is_empty() && rel.len() <= 128,
            "release must be 1..=128 chars"
        );
        let env = if input.environment.trim().is_empty() {
            "production"
        } else {
            input.environment.trim()
        };
        ensure!(env.len() <= 64, "environment must be <= 64 chars");

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        let deployed_at_ms = input.deployed_at_ms.unwrap_or(now_ms);
        let git_sha = input
            .git_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(64).collect::<String>())
            .or_else(|| infer_git_sha_from_release(rel));
        let desc = input
            .description
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(240).collect::<String>());

        self.conn.execute(
            "INSERT INTO apm_deploys (
                project_id, environment, release_name, first_seen_ms, last_seen_ms,
                deployed_at_ms, git_sha, description, source, tx_count, error_count
             ) VALUES (?1, ?2, ?3, ?4, ?4, ?4, ?5, ?6, 'api', 0, 0)
             ON CONFLICT(project_id, environment, release_name) DO UPDATE SET
                deployed_at_ms = excluded.deployed_at_ms,
                git_sha = COALESCE(excluded.git_sha, apm_deploys.git_sha),
                description = COALESCE(excluded.description, apm_deploys.description),
                source = 'api',
                first_seen_ms = MIN(apm_deploys.first_seen_ms, excluded.deployed_at_ms),
                last_seen_ms = MAX(apm_deploys.last_seen_ms, excluded.deployed_at_ms)",
            params![input.project_id, env, rel, deployed_at_ms, git_sha, desc],
        )?;

        let row = self.conn.query_row(
            "SELECT release_name, environment, deployed_at_ms, first_seen_ms, last_seen_ms,
                    git_sha, description, source, tx_count, error_count
             FROM apm_deploys
             WHERE project_id = ?1 AND environment = ?2 AND release_name = ?3",
            params![input.project_id, env, rel],
            |r| {
                Ok(json!({
                    "project_id": input.project_id,
                    "release": r.get::<_, String>(0)?,
                    "environment": r.get::<_, String>(1)?,
                    "deployed_at_ms": r.get::<_, i64>(2)?,
                    "first_seen_ms": r.get::<_, i64>(3)?,
                    "last_seen_ms": r.get::<_, i64>(4)?,
                    "git_sha": r.get::<_, Option<String>>(5)?,
                    "description": r.get::<_, Option<String>>(6)?,
                    "source": r.get::<_, String>(7)?,
                    "tx_count": r.get::<_, i64>(8)?.max(0) as u64,
                    "error_count": r.get::<_, i64>(9)?.max(0) as u64,
                }))
            },
        )?;
        Ok(row)
    }

    pub fn list_deploys(&self, q: &DeployListQuery) -> Result<Value> {
        let limit = q.limit.clamp(1, 100) as i64;
        let env_param = q.environment.as_deref();
        let mut stmt = self.conn.prepare(
            "SELECT release_name, environment, deployed_at_ms, first_seen_ms, last_seen_ms,
                    git_sha, description, source, tx_count, error_count
             FROM apm_deploys
             WHERE project_id = ?1
               AND last_seen_ms >= ?2 AND first_seen_ms <= ?3
               AND (?4 IS NULL OR environment = ?4)
             ORDER BY deployed_at_ms DESC
             LIMIT ?5",
        )?;
        let raw_items = stmt
            .query_map(
                params![q.project_id, q.since_ms, q.until_ms, env_param, limit],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, Option<String>>(5)?,
                        r.get::<_, Option<String>>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, i64>(8)?.max(0) as u64,
                        r.get::<_, i64>(9)?.max(0) as u64,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut sess_stmt = self.conn.prepare(
            "SELECT SUM(total_sessions), SUM(crashed_sessions)
             FROM release_health_1m
             WHERE project_id = ?1 AND environment = ?2 AND release_name = ?3",
        )?;
        let mut items = Vec::with_capacity(raw_items.len());
        for (
            release,
            environment,
            deployed_at_ms,
            first_seen_ms,
            last_seen_ms,
            git_sha,
            description,
            source,
            tx_count,
            error_count,
        ) in raw_items
        {
            let (total_sessions, crashed_sessions): (u64, u64) = sess_stmt
                .query_row(params![q.project_id, &environment, &release], |r| {
                    Ok((
                        r.get::<_, Option<i64>>(0)?.unwrap_or(0).max(0) as u64,
                        r.get::<_, Option<i64>>(1)?.unwrap_or(0).max(0) as u64,
                    ))
                })
                .unwrap_or((0, 0));
            let crash_free_rate = if total_sessions > 0 {
                Some(round4(
                    (total_sessions.saturating_sub(crashed_sessions) as f64)
                        / (total_sessions as f64),
                ))
            } else {
                None
            };
            let err_rate = if tx_count > 0 {
                round4(error_count as f64 / tx_count as f64)
            } else {
                0.0
            };
            items.push(json!({
                "release": release,
                "environment": environment,
                "deployed_at_ms": deployed_at_ms,
                "first_seen_ms": first_seen_ms,
                "last_seen_ms": last_seen_ms,
                "git_sha": git_sha,
                "description": description,
                "source": source,
                "tx_count": tx_count,
                "error_count": error_count,
                "error_rate": err_rate,
                "total_sessions": total_sessions,
                "crash_free_rate": crash_free_rate,
            }));
        }

        Ok(json!({
            "project_id": q.project_id,
            "since_ms": q.since_ms,
            "until_ms": q.until_ms,
            "items": items,
        }))
    }
}

pub fn infer_git_sha_from_release(release_name: &str) -> Option<String> {
    let trimmed = release_name.trim();
    let after_at = trimmed.rsplit_once('@').map(|(_, r)| r).unwrap_or(trimmed);
    let candidate = after_at
        .rsplit_once("-g")
        .map(|(_, r)| r)
        .or_else(|| after_at.rsplit_once('+').map(|(_, r)| r))
        .unwrap_or(after_at);
    let len = candidate.len();
    if (7..=40).contains(&len)
        && candidate.bytes().all(|b| b.is_ascii_hexdigit())
        && (len == 40
            || candidate
                .bytes()
                .any(|b| matches!(b, b'a'..=b'f' | b'A'..=b'F')))
    {
        Some(candidate.to_ascii_lowercase())
    } else {
        None
    }
}

fn matches_op_class(op: &str, op_class: &str) -> bool {
    oxi_ingest::dialect::matches_tx_op_class(op, op_class)
}

fn eff_weight(weighted: f64, raw: f64, row_weighted_count: f64) -> f64 {
    if row_weighted_count > 0.0 {
        weighted
    } else {
        raw
    }
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round4(v: f64) -> f64 {
    (v * 10000.0).round() / 10000.0
}

fn parse_call_stack(call_stack_json: Option<&str>, source_location: Option<&str>) -> Vec<String> {
    if let Some(raw) = call_stack_json
        && let Ok(arr) = serde_json::from_str::<Vec<String>>(raw)
        && !arr.is_empty()
    {
        return arr;
    }
    source_location
        .map(|s| vec![s.to_owned()])
        .unwrap_or_default()
}

pub(crate) fn decompress_zstd_json(bytes: &[u8]) -> Result<Value> {
    let mut decoder = zstd::stream::read::Decoder::new(bytes).context("init zstd decoder")?;
    let mut raw_bytes = Vec::new();
    decoder
        .by_ref()
        .take((oxi_ingest::MAX_TRANSACTION + 1) as u64)
        .read_to_end(&mut raw_bytes)?;
    ensure!(
        raw_bytes.len() <= oxi_ingest::MAX_TRANSACTION,
        "stored payload exceeds max limit"
    );
    Ok(serde_json::from_slice(&raw_bytes)?)
}

fn span_timestamp_us(val: &Value) -> Option<i64> {
    serde_json::from_value::<oxi_ingest::apm::EpochMicros>(val.clone())
        .ok()
        .map(|t| t.0)
}

struct SeqSpan {
    span_id: String,
    parent_span_id: Option<String>,
    op: String,
    is_sql: bool,
    description: String,
    group_key: String,
    start_us: i64,
    dur_us: u64,
    source_location: Option<String>,
    call_stack: Vec<String>,
}

/// Build a Skylight-style hierarchical Event Sequence from stored transaction spans,
/// collapsing consecutive repeated leaf spans (such as N+1 SQL queries).
pub fn build_event_sequence(payload: &Value) -> Vec<Value> {
    let Some(raw_spans) = payload["spans"].as_array() else {
        return Vec::new();
    };
    if raw_spans.is_empty() {
        return Vec::new();
    }

    let root_span_id = payload
        .pointer("/contexts/trace/span_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let tx_start_us = payload
        .get("start_timestamp")
        .and_then(span_timestamp_us)
        .or_else(|| {
            raw_spans
                .iter()
                .filter_map(|s| s.get("start_timestamp").and_then(span_timestamp_us))
                .min()
        })
        .unwrap_or(0);
    let tx_end_us = payload
        .get("timestamp")
        .and_then(span_timestamp_us)
        .unwrap_or(tx_start_us);
    let tx_dur_us = tx_end_us.saturating_sub(tx_start_us).max(1) as u64;

    let mut nodes: Vec<SeqSpan> = Vec::with_capacity(raw_spans.len().min(512));
    let mut id_to_idx: HashMap<String, usize> = HashMap::new();

    for (idx, s) in raw_spans.iter().take(512).enumerate() {
        let sid = s["span_id"]
            .as_str()
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("span-{idx}"));
        let parent = s["parent_span_id"]
            .as_str()
            .filter(|v| !v.is_empty())
            .map(str::to_owned);
        let op = s["op"]
            .as_str()
            .filter(|v| !v.is_empty())
            .unwrap_or("span")
            .to_owned();
        let raw_desc = s["description"].as_str().unwrap_or("").to_owned();
        let db_system = s["data"]["db.system"]
            .as_str()
            .or_else(|| s["data"]["db.system.name"].as_str());
        let is_sql = oxi_ingest::dialect::is_sql_query_span(&op, db_system);
        let group_desc = if is_sql {
            oxi_ingest::apm::normalize_sql(&raw_desc)
        } else {
            raw_desc.clone()
        };
        let s_us = s
            .get("start_timestamp")
            .and_then(span_timestamp_us)
            .unwrap_or(tx_start_us);
        let e_us = s
            .get("timestamp")
            .and_then(span_timestamp_us)
            .unwrap_or(s_us)
            .max(s_us);
        let call_stack = oxi_ingest::apm::extract_call_stack_from_value(&s["data"]);
        let source_location = call_stack.first().cloned();
        let node_idx = nodes.len();
        id_to_idx.insert(sid.clone(), node_idx);
        nodes.push(SeqSpan {
            span_id: sid,
            parent_span_id: parent,
            group_key: format!("{op}\0{group_desc}"),
            op,
            is_sql,
            description: if group_desc.is_empty() {
                raw_desc
            } else {
                group_desc
            },
            start_us: s_us,
            dur_us: (e_us - s_us) as u64,
            source_location,
            call_stack,
        });
    }

    let mut children: HashMap<Option<usize>, Vec<usize>> = HashMap::new();
    for (idx, n) in nodes.iter().enumerate() {
        let parent_idx = n.parent_span_id.as_deref().and_then(|pid| {
            if !root_span_id.is_empty() && pid == root_span_id {
                None
            } else {
                id_to_idx.get(pid).copied().filter(|&p| p != idx)
            }
        });
        children.entry(parent_idx).or_default().push(idx);
    }
    for list in children.values_mut() {
        list.sort_by_key(|&i| nodes[i].start_us);
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_level(
        parent: Option<usize>,
        depth: usize,
        nodes: &[SeqSpan],
        children: &HashMap<Option<usize>, Vec<usize>>,
        tx_start_us: i64,
        tx_dur_us: u64,
        visited: &mut HashSet<usize>,
        out: &mut Vec<Value>,
    ) {
        if depth > 12 || out.len() >= 200 {
            return;
        }
        let Some(list) = children.get(&parent) else {
            return;
        };

        let mut i = 0usize;
        while i < list.len() && out.len() < 200 {
            let idx = list[i];
            if !visited.insert(idx) {
                i += 1;
                continue;
            }
            let node = &nodes[idx];
            let has_kids = children.get(&Some(idx)).is_some_and(|c| !c.is_empty());

            // Group consecutive sibling leaves with identical (op, normalized_description).
            if !has_kids {
                let mut group_idxs = vec![idx];
                let mut j = i + 1;
                while j < list.len() {
                    let next_idx = list[j];
                    let next_has_kids =
                        children.get(&Some(next_idx)).is_some_and(|c| !c.is_empty());
                    if !next_has_kids
                        && nodes[next_idx].group_key == node.group_key
                        && visited.insert(next_idx)
                    {
                        group_idxs.push(next_idx);
                        j += 1;
                    } else {
                        break;
                    }
                }
                let count = group_idxs.len();
                let sum_dur_us: u64 = group_idxs.iter().map(|&k| nodes[k].dur_us).sum();
                let start_off_ms = round2((node.start_us - tx_start_us).max(0) as f64 / 1000.0);
                let dur_ms = round2(sum_dur_us as f64 / 1000.0);
                let span_ids: Vec<&str> = group_idxs
                    .iter()
                    .take(25)
                    .map(|&k| nodes[k].span_id.as_str())
                    .collect();
                let is_sql = node.is_sql;
                out.push(json!({
                    "depth": depth,
                    "op": node.op,
                    "description": node.description,
                    "count": count,
                    "start_offset_ms": start_off_ms,
                    "duration_ms": dur_ms,
                    "self_ms": dur_ms,
                    "pct_of_trace": round2(((sum_dur_us as f64 / tx_dur_us as f64) * 100.0).min(100.0)),
                    "is_n_plus_one": is_sql && count >= 5 && (sum_dur_us >= 2_000 || count >= 10),
                    "source_location": node.source_location,
                    "call_stack": node.call_stack,
                    "span_ids": span_ids,
                }));
                i = j;
                continue;
            }

            let child_sum_us: u64 = children
                .get(&Some(idx))
                .into_iter()
                .flatten()
                .map(|&k| nodes[k].dur_us)
                .sum();
            let self_us = node.dur_us.saturating_sub(child_sum_us);
            out.push(json!({
                "depth": depth,
                "op": node.op,
                "description": node.description,
                "count": 1,
                "start_offset_ms": round2((node.start_us - tx_start_us).max(0) as f64 / 1000.0),
                "duration_ms": round2(node.dur_us as f64 / 1000.0),
                "self_ms": round2(self_us as f64 / 1000.0),
                "pct_of_trace": round2(((node.dur_us as f64 / tx_dur_us as f64) * 100.0).min(100.0)),
                "is_n_plus_one": false,
                "source_location": node.source_location,
                "call_stack": node.call_stack,
                "span_ids": [node.span_id],
            }));
            emit_level(
                Some(idx),
                depth + 1,
                nodes,
                children,
                tx_start_us,
                tx_dur_us,
                visited,
                out,
            );
            i += 1;
        }
    }

    let mut visited = HashSet::with_capacity(nodes.len());
    let mut out = Vec::new();
    emit_level(
        None,
        0,
        &nodes,
        &children,
        tx_start_us,
        tx_dur_us,
        &mut visited,
        &mut out,
    );
    out
}
