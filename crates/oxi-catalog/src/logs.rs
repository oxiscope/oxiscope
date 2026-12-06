//! SQLite Schema v5 structured logs persistence, 1-minute pattern rollups,
//! cross-signal trace/issue correlation, and automated root-cause `diagnose`.

use crate::{IssueListQuery, Store};
use anyhow::{Result, ensure};
use oxi_ingest::logs::ExtractedLog;
use rusqlite::{Connection, Transaction, params};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};

#[derive(Clone, Debug)]
pub struct LogEntry {
    pub project_id: i64,
    pub log: ExtractedLog,
}

#[derive(Clone, Debug)]
pub struct LogRollupDelta {
    pub project_id: i64,
    pub environment: String,
    pub service_name: String,
    pub level: String,
    pub pattern_fingerprint: String,
    pub bucket_minute: i64,
    pub sample_template: String,
    pub sample_body: String,
    pub sample_trace_id: Option<String>,
    pub count: u64,
}

#[derive(Clone, Debug)]
pub struct LogListQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub service_name: Option<String>,
    pub level: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub pattern_fingerprint: Option<String>,
    pub search: Option<String>,
    pub since_ms: i64,
    pub until_ms: i64,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Clone, Debug)]
pub struct LogPatternQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub service_name: Option<String>,
    pub level: Option<String>,
    pub since_ms: i64,
    pub until_ms: i64,
    pub limit: usize,
}

#[derive(Clone, Debug)]
pub struct LogStatsQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub service_name: Option<String>,
    pub since_ms: i64,
    pub until_ms: i64,
}

#[derive(Clone, Debug)]
pub struct DiagnoseQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub since_ms: i64,
    pub until_ms: i64,
}

pub(crate) fn write_log_deltas(
    tx: &Transaction<'_>,
    rollups: &[LogRollupDelta],
    logs: &[LogEntry],
) -> Result<()> {
    if !rollups.is_empty() {
        let mut upsert_rollup = tx.prepare_cached(
            "INSERT INTO log_rollups_1m (
                project_id, environment, service_name, level, pattern_fingerprint, bucket_minute,
                sample_template, sample_body, sample_trace_id, count
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
            ON CONFLICT(project_id, environment, service_name, level, pattern_fingerprint, bucket_minute)
            DO UPDATE SET
                count = count + excluded.count,
                sample_trace_id = COALESCE(log_rollups_1m.sample_trace_id, excluded.sample_trace_id)",
        )?;
        for r in rollups {
            upsert_rollup.execute(params![
                r.project_id,
                r.environment,
                r.service_name,
                r.level,
                r.pattern_fingerprint,
                r.bucket_minute,
                r.sample_template,
                r.sample_body,
                r.sample_trace_id,
                r.count as i64,
            ])?;
        }
    }
    if !logs.is_empty() {
        let mut insert_log = tx.prepare_cached(
            "INSERT OR IGNORE INTO logs (
                id, project_id, timestamp_ms, level, severity_number, service_name,
                environment, release_name, trace_id, span_id,
                pattern_fingerprint, pattern_template, body, attributes_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        )?;
        for entry in logs {
            let l = &entry.log;
            let attrs_json = serde_json::to_string(&l.attributes)?;
            insert_log.execute(params![
                l.id,
                entry.project_id,
                l.timestamp_ms,
                l.level,
                l.severity_number,
                l.service_name,
                l.environment,
                l.release_name,
                l.trace_id,
                l.span_id,
                l.pattern_fingerprint,
                l.pattern_template,
                l.body,
                attrs_json,
            ])?;
        }
    }
    Ok(())
}

pub fn build_rollups_from_logs(project_id: i64, logs: &[ExtractedLog]) -> Vec<LogRollupDelta> {
    #[derive(Hash, PartialEq, Eq)]
    struct Key {
        environment: String,
        service_name: String,
        level: String,
        pattern_fingerprint: String,
        bucket_minute: i64,
    }
    let mut map: HashMap<Key, LogRollupDelta> = HashMap::new();
    for l in logs {
        let bucket_minute = l.timestamp_ms.div_euclid(60_000);
        let key = Key {
            environment: l.environment.clone(),
            service_name: l.service_name.clone(),
            level: l.level.clone(),
            pattern_fingerprint: l.pattern_fingerprint.clone(),
            bucket_minute,
        };
        let entry = map.entry(key).or_insert_with(|| LogRollupDelta {
            project_id,
            environment: l.environment.clone(),
            service_name: l.service_name.clone(),
            level: l.level.clone(),
            pattern_fingerprint: l.pattern_fingerprint.clone(),
            bucket_minute,
            sample_template: l.pattern_template.clone(),
            sample_body: l.body.chars().take(240).collect(),
            sample_trace_id: l.trace_id.clone(),
            count: 0,
        });
        entry.count += 1;
        if entry.sample_trace_id.is_none() && l.trace_id.is_some() {
            entry.sample_trace_id = l.trace_id.clone();
        }
    }
    map.into_values().collect()
}

fn parse_level_filter(level: Option<&str>) -> Result<(Option<&'static str>, Option<i32>)> {
    let Some(raw) = level
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "all")
    else {
        return Ok((None, None));
    };
    match raw.to_ascii_lowercase().as_str() {
        "trace" => Ok((Some("trace"), None)),
        "debug" => Ok((Some("debug"), None)),
        "info" => Ok((Some("info"), None)),
        "warn" | "warning" => Ok((Some("warn"), None)),
        "error" | "err" => Ok((Some("error"), None)),
        "fatal" | "critical" => Ok((Some("fatal"), None)),
        "trace+" => Ok((None, Some(1))),
        "debug+" => Ok((None, Some(5))),
        "info+" => Ok((None, Some(9))),
        "warn+" | "warning+" => Ok((None, Some(13))),
        "error+" | "err+" => Ok((None, Some(17))),
        "fatal+" | "critical+" => Ok((None, Some(21))),
        other => anyhow::bail!("invalid level filter: {other}"),
    }
}

fn row_to_log_json(r: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    let attrs_raw: String = r.get(13)?;
    let attrs: Value = serde_json::from_str(&attrs_raw).unwrap_or_else(|_| json!({}));
    Ok(json!({
        "id": r.get::<_, String>(0)?,
        "project_id": r.get::<_, i64>(1)?,
        "timestamp_ms": r.get::<_, i64>(2)?,
        "level": r.get::<_, String>(3)?,
        "severity_number": r.get::<_, i32>(4)?,
        "service": r.get::<_, String>(5)?,
        "environment": r.get::<_, String>(6)?,
        "release": r.get::<_, Option<String>>(7)?,
        "trace_id": r.get::<_, Option<String>>(8)?,
        "span_id": r.get::<_, Option<String>>(9)?,
        "pattern_fingerprint": r.get::<_, String>(10)?,
        "pattern_template": r.get::<_, String>(11)?,
        "body": r.get::<_, String>(12)?,
        "attributes": attrs,
    }))
}

pub(crate) fn query_logs_for_trace(
    conn: &Connection,
    trace_id: &str,
    limit: usize,
) -> Result<Vec<Value>> {
    let mut stmt = conn.prepare(
        "SELECT id, project_id, timestamp_ms, level, severity_number, service_name,
                environment, release_name, trace_id, span_id,
                pattern_fingerprint, pattern_template, body, attributes_json
         FROM logs
         WHERE trace_id = ?1
         ORDER BY timestamp_ms ASC, id ASC
         LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![trace_id, limit as i64], row_to_log_json)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn level_priority(level: &str) -> u8 {
    match level {
        "fatal" => 5,
        "error" => 4,
        "warn" => 3,
        "info" => 2,
        "debug" => 1,
        _ => 0,
    }
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round4(v: f64) -> f64 {
    (v * 10000.0).round() / 10000.0
}

impl Store {
    pub fn ingest_logs(&mut self, project_id: i64, logs: &[ExtractedLog]) -> Result<Value> {
        ensure!(project_id >= 1, "invalid project_id");
        if logs.is_empty() {
            return Ok(json!({"accepted": 0, "patterns": 0}));
        }
        let rollups = build_rollups_from_logs(project_id, logs);
        let entries: Vec<LogEntry> = logs
            .iter()
            .cloned()
            .map(|log| LogEntry { project_id, log })
            .collect();
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        write_log_deltas(&tx, &rollups, &entries)?;
        tx.commit()?;
        let unique_patterns: BTreeSet<&str> = logs
            .iter()
            .map(|l| l.pattern_fingerprint.as_str())
            .collect();
        Ok(json!({
            "accepted": logs.len(),
            "patterns": unique_patterns.len(),
        }))
    }

    pub fn query_logs(&self, q: &LogListQuery) -> Result<Value> {
        let limit = q.limit.clamp(1, 200);
        let offset = q.offset.min(1_000_000);
        let (exact_level, min_sev) = parse_level_filter(q.level.as_deref())?;
        let search_lower = q
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let trace_norm = q
            .trace_id
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        let mut stmt = self.conn.prepare(
            "SELECT id, project_id, timestamp_ms, level, severity_number, service_name,
                    environment, release_name, trace_id, span_id,
                    pattern_fingerprint, pattern_template, body, attributes_json
             FROM logs
             WHERE project_id = ?1
               AND timestamp_ms >= ?2 AND timestamp_ms <= ?3
               AND (?4 IS NULL OR environment = ?4)
               AND (?5 IS NULL OR service_name = ?5)
               AND (?6 IS NULL OR level = ?6)
               AND (?7 IS NULL OR severity_number >= ?7)
               AND (?8 IS NULL OR trace_id = ?8)
               AND (?9 IS NULL OR span_id = ?9)
               AND (?10 IS NULL OR pattern_fingerprint = ?10)
               AND (?11 IS NULL OR INSTR(LOWER(body), ?11) > 0 OR INSTR(LOWER(attributes_json), ?11) > 0)
             ORDER BY timestamp_ms DESC, id DESC
             LIMIT ?12 OFFSET ?13",
        )?;
        let rows = stmt.query_map(
            params![
                q.project_id,
                q.since_ms,
                q.until_ms,
                q.environment.as_deref().filter(|s| !s.is_empty()),
                q.service_name.as_deref().filter(|s| !s.is_empty()),
                exact_level,
                min_sev,
                trace_norm.as_deref(),
                q.span_id.as_deref().filter(|s| !s.is_empty()),
                q.pattern_fingerprint.as_deref().filter(|s| !s.is_empty()),
                search_lower.as_deref(),
                (limit + 1) as i64,
                offset as i64,
            ],
            row_to_log_json,
        )?;
        let mut items = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        let next_offset = if items.len() > limit {
            items.pop();
            Some(offset + limit)
        } else {
            None
        };
        Ok(json!({
            "project_id": q.project_id,
            "since_ms": q.since_ms,
            "until_ms": q.until_ms,
            "items": items,
            "next_offset": next_offset,
        }))
    }

    pub fn log_patterns(&self, q: &LogPatternQuery) -> Result<Value> {
        let (exact_level, min_sev) = parse_level_filter(q.level.as_deref())?;
        let since_min = q.since_ms.div_euclid(60_000);
        let until_min = q.until_ms.div_euclid(60_000);
        let span_mins = (until_min - since_min + 1).max(1);
        let prev_until_min = since_min - 1;
        let prev_since_min = since_min - span_mins;
        let limit = q.limit.clamp(1, 100);

        let mut stmt = self.conn.prepare(
            "SELECT environment, service_name, level, pattern_fingerprint,
                    MAX(sample_template), MAX(sample_body), MAX(sample_trace_id),
                    SUM(CASE WHEN bucket_minute >= ?2 AND bucket_minute <= ?3 THEN count ELSE 0 END) AS cur_count,
                    SUM(CASE WHEN bucket_minute >= ?4 AND bucket_minute < ?2 THEN count ELSE 0 END) AS prev_count
             FROM log_rollups_1m
             WHERE project_id = ?1
               AND bucket_minute >= ?4 AND bucket_minute <= ?3
               AND (?5 IS NULL OR environment = ?5)
               AND (?6 IS NULL OR service_name = ?6)
               AND (?7 IS NULL OR level = ?7)
             GROUP BY environment, service_name, level, pattern_fingerprint
             HAVING cur_count > 0",
        )?;
        let env = q.environment.as_deref().filter(|s| !s.is_empty());
        let svc = q.service_name.as_deref().filter(|s| !s.is_empty());
        let rows = stmt.query_map(
            params![
                q.project_id,
                since_min,
                until_min,
                prev_since_min,
                env,
                svc,
                exact_level,
            ],
            |r| {
                let level: String = r.get(2)?;
                let (_, min_check) = crate::logs::normalize_level_min(&level);
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    level,
                    min_check,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, i64>(7)?.max(0) as u64,
                    r.get::<_, i64>(8)?.max(0) as u64,
                ))
            },
        )?;
        let _ = prev_until_min;
        let mut items = Vec::new();
        for row in rows {
            let (
                environment,
                service,
                level,
                sev,
                pattern_fp,
                template,
                sample_body,
                sample_trace_id,
                count,
                prev_count,
            ) = row?;
            if let Some(min_s) = min_sev
                && sev < min_s
            {
                continue;
            }
            let is_new = prev_count == 0;
            let delta_pct = if prev_count > 0 {
                Some(round2(
                    ((count as f64 - prev_count as f64) / (prev_count as f64)) * 100.0,
                ))
            } else {
                None
            };
            items.push((
                level_priority(&level),
                count,
                json!({
                    "pattern_fingerprint": pattern_fp,
                    "service": service,
                    "environment": environment,
                    "level": level,
                    "count": count,
                    "prev_count": prev_count,
                    "is_new": is_new,
                    "delta_pct": delta_pct,
                    "pattern_template": template,
                    "sample_body": sample_body,
                    "sample_trace_id": sample_trace_id,
                }),
            ));
        }
        items.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
        items.truncate(limit);
        let out: Vec<Value> = items.into_iter().map(|(_, _, v)| v).collect();
        Ok(json!({
            "project_id": q.project_id,
            "since_ms": q.since_ms,
            "until_ms": q.until_ms,
            "items": out,
        }))
    }

    pub fn log_stats(&self, q: &LogStatsQuery) -> Result<Value> {
        let since_min = q.since_ms.div_euclid(60_000);
        let until_min = q.until_ms.div_euclid(60_000);
        let env = q.environment.as_deref().filter(|s| !s.is_empty());
        let svc = q.service_name.as_deref().filter(|s| !s.is_empty());

        let mut stmt = self.conn.prepare(
            "SELECT service_name, level, bucket_minute, SUM(count)
             FROM log_rollups_1m
             WHERE project_id = ?1 AND bucket_minute >= ?2 AND bucket_minute <= ?3
               AND (?4 IS NULL OR environment = ?4)
               AND (?5 IS NULL OR service_name = ?5)
             GROUP BY service_name, level, bucket_minute",
        )?;
        let rows = stmt.query_map(params![q.project_id, since_min, until_min, env, svc], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?.max(0) as u64,
            ))
        })?;

        let mut total_logs = 0u64;
        let mut error_logs = 0u64;
        let mut warn_logs = 0u64;
        let mut by_level: HashMap<String, u64> = HashMap::new();
        let mut by_service: HashMap<String, (u64, u64)> = HashMap::new();
        let mut by_minute: HashMap<i64, (u64, u64)> = HashMap::new();

        for row in rows {
            let (service, level, minute, count) = row?;
            total_logs += count;
            if matches!(level.as_str(), "error" | "fatal") {
                error_logs += count;
            } else if level == "warn" {
                warn_logs += count;
            }
            *by_level.entry(level.clone()).or_default() += count;
            let svc_entry = by_service.entry(service).or_default();
            svc_entry.0 += count;
            if matches!(level.as_str(), "error" | "fatal") {
                svc_entry.1 += count;
            }
            let min_entry = by_minute.entry(minute).or_default();
            min_entry.0 += count;
            if matches!(level.as_str(), "error" | "fatal") {
                min_entry.1 += count;
            }
        }

        let mut services_list: Vec<Value> = by_service
            .into_iter()
            .map(|(service, (total, errors))| {
                json!({
                    "service": service,
                    "total_logs": total,
                    "error_logs": errors,
                    "error_rate": if total > 0 { round4(errors as f64 / total as f64) } else { 0.0 },
                })
            })
            .collect();
        services_list.sort_by(|a, b| {
            b["error_logs"]
                .as_u64()
                .cmp(&a["error_logs"].as_u64())
                .then_with(|| b["total_logs"].as_u64().cmp(&a["total_logs"].as_u64()))
        });

        let mut timeseries: Vec<(i64, u64, u64)> =
            by_minute.into_iter().map(|(m, (t, e))| (m, t, e)).collect();
        timeseries.sort_by_key(|a| a.0);

        Ok(json!({
            "project_id": q.project_id,
            "since_ms": q.since_ms,
            "until_ms": q.until_ms,
            "total_logs": total_logs,
            "error_logs": error_logs,
            "warn_logs": warn_logs,
            "error_rate": if total_logs > 0 { round4(error_logs as f64 / total_logs as f64) } else { 0.0 },
            "by_level": by_level,
            "by_service": services_list,
            "timeseries": timeseries.into_iter().map(|(m, t, e)| json!({
                "timestamp_ms": m * 60_000,
                "total": t,
                "errors": e,
            })).collect::<Vec<_>>(),
        }))
    }

    pub fn issue_context(&self, id: &str) -> Result<Option<Value>> {
        let Some(issue) = self.issue(id)? else {
            return Ok(None);
        };
        let category = issue["category"].as_str().unwrap_or("error");
        let latest_id = issue["latest_event_id"].as_str().unwrap_or("");
        let mut latest_event: Option<Value> = None;
        let mut trace_id: Option<String> = None;
        let mut in_app_frames: Vec<Value> = Vec::new();
        let mut linked_trace: Option<Value> = None;

        if !latest_id.is_empty() {
            if category == "performance" {
                if let Some(tr) = self.apm_trace(latest_id)? {
                    trace_id = tr["trace_id"].as_str().map(str::to_owned);
                    linked_trace = Some(summarize_trace(&tr));
                    latest_event = Some(tr);
                }
            } else if let Some(ev) = self.event(latest_id)? {
                trace_id = ev
                    .pointer("/contexts/trace/trace_id")
                    .and_then(Value::as_str)
                    .map(|s| s.to_ascii_lowercase())
                    .filter(|s| !s.is_empty());
                if let Some(values) = ev.pointer("/exception/values").and_then(Value::as_array) {
                    for exc in values {
                        if let Some(frames) =
                            exc.pointer("/stacktrace/frames").and_then(Value::as_array)
                        {
                            for f in frames.iter().rev() {
                                if f.get("in_app").and_then(Value::as_bool) != Some(false) {
                                    in_app_frames.push(json!({
                                        "filename": f.get("filename").or_else(|| f.get("abs_path")),
                                        "function": f.get("function"),
                                        "lineno": f.get("lineno"),
                                    }));
                                    if in_app_frames.len() >= 10 {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                if let Some(tid) = trace_id.as_deref()
                    && let Some(tr) = self.apm_trace(tid)?
                {
                    linked_trace = Some(summarize_trace(&tr));
                }
                latest_event = Some(ev);
            }
        }

        let correlated_logs = if let Some(tid) = trace_id.as_deref() {
            query_logs_for_trace(&self.conn, tid, 25)?
        } else {
            let project_id = issue["project_id"].as_i64().unwrap_or(1);
            let last_seen = issue["last_seen"].as_i64().unwrap_or(0);
            let fallback = self.query_logs(&LogListQuery {
                project_id,
                environment: None,
                service_name: None,
                level: Some("warn+".into()),
                trace_id: None,
                span_id: None,
                pattern_fingerprint: None,
                search: None,
                since_ms: last_seen.saturating_sub(60_000),
                until_ms: last_seen.saturating_add(5_000),
                limit: 10,
                offset: 0,
            })?;
            fallback["items"].as_array().cloned().unwrap_or_default()
        };

        let mut next_commands = Vec::new();
        if let Some(tid) = trace_id.as_deref() {
            next_commands.push(format!("oxi trace {tid}"));
            next_commands.push(format!("oxi logs query --trace-id {tid}"));
        }
        next_commands.push(format!("oxi issue resolve {id}"));

        Ok(Some(json!({
            "issue": issue,
            "event": latest_event,
            "trace_id": trace_id,
            "in_app_frames": in_app_frames,
            "linked_trace": linked_trace,
            "correlated_logs": correlated_logs,
            "next_commands": next_commands,
        })))
    }

    pub fn diagnose(&self, q: &DiagnoseQuery) -> Result<Value> {
        let queue = self.queue_stats()?;
        let unresolved_err = self.issues_filtered(&IssueListQuery {
            project_id: Some(q.project_id),
            status: Some("unresolved".into()),
            category: Some("error".into()),
            limit: 10,
            offset: 0,
        })?;
        let unresolved_perf = self.issues_filtered(&IssueListQuery {
            project_id: Some(q.project_id),
            status: Some("unresolved".into()),
            category: Some("performance".into()),
            limit: 10,
            offset: 0,
        })?;
        let endpoints = self.apm_endpoints(&crate::apm::EndpointListQuery {
            project_id: q.project_id,
            environment: q.environment.clone(),
            op_class: "all".into(),
            since_ms: q.since_ms,
            until_ms: q.until_ms,
            sort: "impact".into(),
            limit: 10,
        })?;
        let n_plus_one = self.apm_n_plus_one(
            q.project_id,
            q.environment.as_deref(),
            q.since_ms,
            q.until_ms,
            5,
        )?;
        let log_stats = self.log_stats(&LogStatsQuery {
            project_id: q.project_id,
            environment: q.environment.clone(),
            service_name: None,
            since_ms: q.since_ms,
            until_ms: q.until_ms,
        })?;
        let log_patterns = self.log_patterns(&LogPatternQuery {
            project_id: q.project_id,
            environment: q.environment.clone(),
            service_name: None,
            level: Some("warn+".into()),
            since_ms: q.since_ms,
            until_ms: q.until_ms,
            limit: 8,
        })?;
        let releases = self.release_health(
            q.project_id,
            q.environment.as_deref(),
            q.since_ms,
            q.until_ms,
            5,
        )?;
        let deploys = self.list_deploys(&crate::apm::DeployListQuery {
            project_id: q.project_id,
            environment: q.environment.clone(),
            since_ms: q.since_ms,
            until_ms: q.until_ms,
            limit: 5,
        })?;
        let trends = self.apm_latency_trends(&crate::trends::LatencyTrendsQuery {
            project_id: q.project_id,
            environment: q.environment.clone(),
            transaction_name: None,
            segment: None,
            since_ms: q.since_ms,
            until_ms: q.until_ms,
            bucket_minutes: None,
        })?;
        let monitors = self.cron_monitors(q.project_id, q.environment.as_deref(), 10)?;

        let mut findings: Vec<Value> = Vec::new();
        let mut recommended_commands: BTreeSet<String> = BTreeSet::new();
        let mut critical_hits = 0usize;
        let mut warning_hits = 0usize;

        let pending = queue["pending_events"].as_i64().unwrap_or(0);
        if pending > 1000 {
            warning_hits += 1;
            findings.push(json!({
                "severity": "warning",
                "signal": "queue",
                "title": format!("Indexer backlog: {pending} pending events waiting"),
                "command": "oxi queue",
            }));
            recommended_commands.insert("oxi queue".into());
        }

        if let Some(items) = unresolved_err["items"].as_array() {
            for item in items.iter().take(5) {
                let regs = item["regression_count"].as_i64().unwrap_or(0);
                let count = item["count"].as_i64().unwrap_or(0);
                let id = item["id"].as_str().unwrap_or("");
                let title = item["title"].as_str().unwrap_or("Error issue");
                let sev = if regs > 0 || count >= 10 {
                    critical_hits += 1;
                    "critical"
                } else {
                    warning_hits += 1;
                    "warning"
                };
                let cmd = format!("oxi issue context {id}");
                recommended_commands.insert(cmd.clone());
                findings.push(json!({
                    "severity": sev,
                    "signal": "errors",
                    "issue_id": id,
                    "title": title,
                    "detail": format!("count={count}, regressions={regs}, culprit={}", item["culprit"].as_str().unwrap_or("-")),
                    "command": cmd,
                }));
            }
        }

        if let Some(items) = unresolved_perf["items"].as_array() {
            for item in items.iter().take(3) {
                warning_hits += 1;
                let id = item["id"].as_str().unwrap_or("");
                let cmd = format!("oxi issue context {id}");
                recommended_commands.insert(cmd.clone());
                findings.push(json!({
                    "severity": "warning",
                    "signal": "performance",
                    "issue_id": id,
                    "title": item["title"].as_str().unwrap_or("N+1 Performance Issue"),
                    "detail": format!("culprit={}, occurrences={}", item["culprit"].as_str().unwrap_or("-"), item["count"].as_i64().unwrap_or(0)),
                    "command": cmd,
                }));
            }
        }

        if let Some(items) = endpoints["items"].as_array() {
            for ep in items.iter().take(3) {
                let misery = ep["user_misery"].as_f64().unwrap_or(0.0);
                let err_rate = ep["error_rate"].as_f64().unwrap_or(0.0);
                let p99 = ep["p99_ms"].as_f64().unwrap_or(0.0);
                let tx = ep["transaction"].as_str().unwrap_or("");
                if err_rate >= 0.05 || misery >= 0.15 || p99 >= 1000.0 {
                    let sev = if err_rate >= 0.05 || p99 >= 2000.0 {
                        critical_hits += 1;
                        "critical"
                    } else {
                        warning_hits += 1;
                        "warning"
                    };
                    let bottleneck = dominant_breakdown(&ep["breakdown_ms"]);
                    let cmd = format!("oxi endpoint \"{tx}\"");
                    recommended_commands.insert(cmd.clone());
                    findings.push(json!({
                        "severity": sev,
                        "signal": "apm",
                        "title": format!("Degraded endpoint {tx} (p99={p99:.1}ms, misery={:.1}%, err={:.1}%)", misery * 100.0, err_rate * 100.0),
                        "detail": format!("Dominant time spent in {bottleneck}"),
                        "command": cmd,
                    }));
                }
                if ep["high_allocations"].as_bool().unwrap_or(false) {
                    let allocs = ep["avg_allocations"].as_u64().unwrap_or(0);
                    let sev = if self.high_allocations_critical > 0
                        && allocs >= self.high_allocations_critical
                    {
                        critical_hits += 1;
                        "critical"
                    } else {
                        warning_hits += 1;
                        "warning"
                    };
                    let cmd = format!("oxi endpoint \"{tx}\"");
                    recommended_commands.insert(cmd.clone());
                    findings.push(json!({
                        "severity": sev,
                        "signal": "allocations",
                        "title": format!("High memory allocations on {tx} (~{allocs} allocs/req)"),
                        "detail": "Instrument object allocations in controller/service loops",
                        "command": cmd,
                    }));
                }
            }
        }

        if let Some(anoms) = trends["anomalies"].as_array() {
            for anom in anoms.iter().take(4) {
                let sev = anom["severity"].as_str().unwrap_or("warning");
                if sev == "critical" {
                    critical_hits += 1;
                } else {
                    warning_hits += 1;
                }
                let cmd = format!("oxi trends --project {}", q.project_id);
                recommended_commands.insert(cmd.clone());
                findings.push(json!({
                    "severity": sev,
                    "signal": "trends",
                    "kind": anom["kind"],
                    "title": format!(
                        "{}: {}",
                        anom["scope"].as_str().unwrap_or("project"),
                        anom["detail"].as_str().unwrap_or("trend anomaly")
                    ),
                    "suspected_release": anom["suspected_release"],
                    "command": cmd,
                }));
            }
        }

        if let Some(items) = n_plus_one["items"].as_array()
            && !items.is_empty()
        {
            recommended_commands.insert("oxi n-plus-one".into());
        }

        let err_logs = log_stats["error_logs"].as_u64().unwrap_or(0);
        let log_err_rate = log_stats["error_rate"].as_f64().unwrap_or(0.0);
        if err_logs > 0 {
            if log_err_rate >= 0.10 || err_logs >= 20 {
                critical_hits += 1;
            } else {
                warning_hits += 1;
            }
            if let Some(pats) = log_patterns["items"].as_array() {
                for p in pats.iter().take(3) {
                    let fp = p["pattern_fingerprint"].as_str().unwrap_or("");
                    let svc = p["service"].as_str().unwrap_or("app");
                    let lvl = p["level"].as_str().unwrap_or("info");
                    let cnt = p["count"].as_u64().unwrap_or(0);
                    let tpl = p["pattern_template"].as_str().unwrap_or("");
                    let cmd = p["sample_trace_id"]
                        .as_str()
                        .map(|t| format!("oxi trace {t}"))
                        .unwrap_or_else(|| format!("oxi logs query --pattern {fp}"));
                    recommended_commands.insert(cmd.clone());
                    findings.push(json!({
                        "severity": if matches!(lvl, "error" | "fatal") { "critical" } else { "warning" },
                        "signal": "logs",
                        "pattern_fingerprint": fp,
                        "title": format!("[{svc}/{lvl}] x{cnt} {}: {tpl}", if p["is_new"].as_bool().unwrap_or(false) { "(NEW)" } else { "" }),
                        "command": cmd,
                    }));
                }
            }
        }

        if let Some(items) = releases["items"].as_array() {
            for r in items {
                let cfr = r["crash_free_rate"].as_f64().unwrap_or(1.0);
                if cfr < 0.99 {
                    critical_hits += 1;
                    recommended_commands.insert("oxi releases".into());
                    findings.push(json!({
                        "severity": "critical",
                        "signal": "releases",
                        "title": format!("Release {} crash-free rate dropped to {:.2}%", r["release"].as_str().unwrap_or(""), cfr * 100.0),
                        "command": "oxi releases",
                    }));
                }
            }
        }

        if let Some(items) = monitors["items"].as_array() {
            for m in items {
                if m["last_status"].as_str() != Some("ok") {
                    critical_hits += 1;
                    recommended_commands.insert("oxi monitors".into());
                    findings.push(json!({
                        "severity": "critical",
                        "signal": "monitors",
                        "title": format!("Cron monitor {} status={}", m["monitor_slug"].as_str().unwrap_or(""), m["last_status"].as_str().unwrap_or("unknown")),
                        "command": "oxi monitors",
                    }));
                }
            }
        }

        let health_status = if critical_hits > 0 {
            "critical"
        } else if warning_hits > 0 {
            "warning"
        } else {
            "healthy"
        };

        let summary = format!(
            "health={health_status}; unresolved_errors={}, unresolved_perf={}, error_logs={}, endpoints={}, active_findings={}",
            unresolved_err["items"].as_array().map_or(0, Vec::len),
            unresolved_perf["items"].as_array().map_or(0, Vec::len),
            err_logs,
            endpoints["items"].as_array().map_or(0, Vec::len),
            findings.len()
        );

        Ok(json!({
            "project_id": q.project_id,
            "since_ms": q.since_ms,
            "until_ms": q.until_ms,
            "health_status": health_status,
            "summary": summary,
            "findings": findings,
            "recommended_commands": recommended_commands.into_iter().collect::<Vec<_>>(),
            "metrics": {
                "queue": queue,
                "unresolved_errors": unresolved_err["items"].as_array().map_or(0, Vec::len),
                "unresolved_perf": unresolved_perf["items"].as_array().map_or(0, Vec::len),
                "endpoints": endpoints["items"],
                "n_plus_one": n_plus_one["items"],
                "logs": {
                    "total_logs": log_stats["total_logs"],
                    "error_logs": log_stats["error_logs"],
                    "warn_logs": log_stats["warn_logs"],
                    "error_rate": log_stats["error_rate"],
                    "top_patterns": log_patterns["items"],
                },
                "releases": releases["items"],
                "deploys": deploys["items"],
                "trends": {
                    "comparison": trends["comparison"],
                    "deploy_comparison": trends["deploy_comparison"],
                    "anomalies": trends["anomalies"],
                },
                "monitors": monitors["items"],
            }
        }))
    }
}

fn summarize_trace(tr: &Value) -> Value {
    json!({
        "event_id": tr["event_id"],
        "trace_id": tr["trace_id"],
        "transaction": tr["transaction"],
        "duration_ms": tr["duration_ms"],
        "breakdown_ms": tr["breakdown_ms"],
        "span_count": tr["span_count"],
        "has_n_plus_one": tr["has_n_plus_one"],
    })
}

fn dominant_breakdown(breakdown: &Value) -> String {
    let mut best_key = "app";
    let mut best_ms = -1.0f64;
    for k in ["db", "http", "cache", "view", "app"] {
        let v = breakdown[k].as_f64().unwrap_or(0.0);
        if v > best_ms {
            best_ms = v;
            best_key = k;
        }
    }
    format!("{best_key} ({best_ms:.2}ms)")
}

pub(crate) fn normalize_level_min(level: &str) -> (&'static str, i32) {
    match level {
        "trace" => ("trace", 1),
        "debug" => ("debug", 5),
        "info" => ("info", 9),
        "warn" => ("warn", 13),
        "error" => ("error", 17),
        _ => ("fatal", 21),
    }
}
