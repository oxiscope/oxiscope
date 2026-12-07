//! Cross-window APM latency trends, deploy timeline alignment, endpoint regression
//! movers, traffic surge, and high-allocation anomaly detection.

use crate::{Store, apm::DeployListQuery};
use anyhow::Result;
use oxi_ingest::apm::LatencyHistogram;
use rusqlite::params;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug)]
pub struct LatencyTrendsQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub transaction_name: Option<String>,
    pub segment: Option<String>,
    pub since_ms: i64,
    pub until_ms: i64,
    pub bucket_minutes: Option<i64>,
}

#[derive(Clone, Default)]
struct WindowAccum {
    count: u64,
    error_count: u64,
    n_plus_one_count: u64,
    weighted_count: f64,
    weighted_error_count: f64,
    weighted_n_plus_one_count: f64,
    weighted_duration_us: f64,
    weighted_allocations: f64,
    hist: LatencyHistogram,
    minutes: BTreeMap<i64, ()>,
}

impl WindowAccum {
    fn record_row(&mut self, r: &RollupSampleRow) {
        self.count = self.count.saturating_add(r.count);
        self.error_count = self.error_count.saturating_add(r.error_count);
        self.n_plus_one_count = self.n_plus_one_count.saturating_add(r.n_plus_one_count);
        self.weighted_count += r.weighted_count;
        self.weighted_error_count += r.weighted_error_count;
        self.weighted_n_plus_one_count += r.weighted_n_plus_one_count;
        self.weighted_duration_us += r.weighted_duration_us;
        self.weighted_allocations += r.weighted_allocations;
        if let Some(h) = LatencyHistogram::from_bytes(&r.hist_blob) {
            self.hist.merge(&h);
        }
        self.minutes.insert(r.bucket_minute, ());
    }

    fn effective_denom(&self) -> f64 {
        self.weighted_count.max(self.count as f64)
    }

    fn estimated_count(&self) -> u64 {
        (self.weighted_count.round() as u64).max(self.count)
    }

    fn p50_ms(&self) -> f64 {
        self.hist.quantile_ms(0.50)
    }

    fn p95_ms(&self) -> f64 {
        self.hist.quantile_ms(0.95)
    }

    fn p99_ms(&self) -> f64 {
        self.hist.quantile_ms(0.99)
    }

    fn mean_ms(&self) -> f64 {
        let d = self.effective_denom();
        if d <= 0.0 {
            0.0
        } else {
            round2((self.weighted_duration_us / d) / 1000.0)
        }
    }

    fn error_rate(&self) -> f64 {
        let d = self.effective_denom();
        if d <= 0.0 {
            0.0
        } else {
            round4(self.weighted_error_count / d)
        }
    }

    fn avg_allocations(&self) -> u64 {
        let d = self.effective_denom();
        if d <= 0.0 {
            0
        } else {
            (self.weighted_allocations / d).round() as u64
        }
    }

    fn rpm(&self, window_minutes: f64) -> f64 {
        round2(self.effective_denom() / window_minutes.max(1.0))
    }

    fn to_json(&self, window_minutes: f64) -> Value {
        json!({
            "count": self.count,
            "estimated_count": self.estimated_count(),
            "rpm": self.rpm(window_minutes),
            "error_count": self.error_count,
            "error_rate": self.error_rate(),
            "n_plus_one_count": self.n_plus_one_count,
            "p50_ms": self.p50_ms(),
            "p95_ms": self.p95_ms(),
            "p99_ms": self.p99_ms(),
            "mean_ms": self.mean_ms(),
            "avg_allocations": self.avg_allocations(),
        })
    }
}

struct RollupSampleRow {
    transaction_name: String,
    bucket_minute: i64,
    count: u64,
    error_count: u64,
    n_plus_one_count: u64,
    weighted_count: f64,
    weighted_error_count: f64,
    weighted_n_plus_one_count: f64,
    weighted_duration_us: f64,
    weighted_allocations: f64,
    hist_blob: Vec<u8>,
}

impl Store {
    /// Compute bucketed latency/throughput/allocation time-series, deploy timeline alignment,
    /// baseline vs current regression deltas, endpoint movers, and structured anomalies.
    pub fn apm_latency_trends(&self, q: &LatencyTrendsQuery) -> Result<Value> {
        let base_tx = q
            .transaction_name
            .as_deref()
            .map(oxi_ingest::dialect::split_inline_segment);
        let inline_seg = base_tx.as_ref().and_then(|(_, s)| s.clone());
        let tx_filter = base_tx.map(|(b, _)| b).filter(|s| !s.trim().is_empty());
        let effective_seg = q
            .segment
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(inline_seg);

        let since_min = q.since_ms.div_euclid(60_000);
        let until_min = q.until_ms.div_euclid(60_000).max(since_min);
        let span_mins = (until_min - since_min + 1).max(1);
        let bucket_minutes = choose_bucket_minutes(span_mins, q.bucket_minutes);
        let baseline_since_min = since_min - span_mins;
        let baseline_since_ms = baseline_since_min * 60_000;
        let env_param = q.environment.as_deref();

        let rows = self.load_trend_rows(
            q.project_id,
            env_param,
            tx_filter.as_deref(),
            effective_seg.as_deref(),
            baseline_since_min,
            until_min,
        )?;

        let deploys_res = self.list_deploys(&DeployListQuery {
            project_id: q.project_id,
            environment: q.environment.clone(),
            since_ms: baseline_since_ms,
            until_ms: q.until_ms,
            limit: 50,
        })?;
        let all_deploys = deploys_res["items"].as_array().cloned().unwrap_or_default();
        let window_deploys: Vec<Value> = all_deploys
            .iter()
            .filter(|d| {
                let ts = d["deployed_at_ms"].as_i64().unwrap_or(0);
                let last_ts = d["last_seen_ms"].as_i64().unwrap_or(ts);
                last_ts >= q.since_ms && ts <= q.until_ms
            })
            .cloned()
            .collect();

        let mut bucket_map: BTreeMap<i64, WindowAccum> = BTreeMap::new();
        let mut current_win = WindowAccum::default();
        let mut prev_win = WindowAccum::default();
        let mut current_rows: Vec<&RollupSampleRow> = Vec::new();
        let mut per_tx_current: HashMap<&str, WindowAccum> = HashMap::new();
        let mut per_tx_prev: HashMap<&str, WindowAccum> = HashMap::new();

        for r in &rows {
            if r.bucket_minute >= since_min && r.bucket_minute <= until_min {
                let b_min = r.bucket_minute.div_euclid(bucket_minutes) * bucket_minutes;
                bucket_map.entry(b_min).or_default().record_row(r);
                current_win.record_row(r);
                per_tx_current
                    .entry(r.transaction_name.as_str())
                    .or_default()
                    .record_row(r);
                current_rows.push(r);
            } else if r.bucket_minute >= baseline_since_min && r.bucket_minute < since_min {
                prev_win.record_row(r);
                per_tx_prev
                    .entry(r.transaction_name.as_str())
                    .or_default()
                    .record_row(r);
            }
        }

        let series: Vec<Value> = bucket_map
            .iter()
            .map(|(&b_min, acc)| {
                let bucket_start_ms = b_min * 60_000;
                let bucket_end_ms = (b_min + bucket_minutes) * 60_000;
                let deploys_in_bucket: Vec<&str> = window_deploys
                    .iter()
                    .filter_map(|d| {
                        let ts = d["deployed_at_ms"].as_i64()?;
                        (ts >= bucket_start_ms && ts < bucket_end_ms)
                            .then(|| d["release"].as_str())
                            .flatten()
                    })
                    .collect();
                json!({
                    "bucket_start_ms": bucket_start_ms,
                    "bucket_end_ms": bucket_end_ms,
                    "count": acc.count,
                    "estimated_count": acc.estimated_count(),
                    "rpm": acc.rpm(bucket_minutes as f64),
                    "error_count": acc.error_count,
                    "error_rate": acc.error_rate(),
                    "p50_ms": acc.p50_ms(),
                    "p95_ms": acc.p95_ms(),
                    "p99_ms": acc.p99_ms(),
                    "mean_ms": acc.mean_ms(),
                    "avg_allocations": acc.avg_allocations(),
                    "deploys": deploys_in_bucket,
                })
            })
            .collect();

        let (cmp_mode, base_acc, cmp_cur_acc, base_mins, cur_mins) = if prev_win.count > 0 {
            (
                "previous_window",
                prev_win.clone(),
                current_win.clone(),
                span_mins as f64,
                span_mins as f64,
            )
        } else if let Some((early, late, e_mins, l_mins)) = split_intra_window(&current_rows) {
            ("intra_window_split", early, late, e_mins, l_mins)
        } else {
            (
                "insufficient_baseline",
                WindowAccum::default(),
                current_win.clone(),
                span_mins as f64,
                span_mins as f64,
            )
        };

        let comparison =
            build_comparison_json(cmp_mode, &base_acc, &cmp_cur_acc, base_mins, cur_mins);
        let deploy_comparison = compute_deploy_comparison(&rows, &all_deploys);

        let suspected_release = deploy_comparison
            .as_ref()
            .and_then(|dc| dc["current_release"].as_str().map(str::to_owned))
            .or_else(|| {
                window_deploys
                    .first()
                    .and_then(|d| d["release"].as_str().map(str::to_owned))
            });

        let alloc_thresholds = (self.high_allocations_warn, self.high_allocations_critical);
        let mut anomalies = Vec::new();
        if cmp_mode != "insufficient_baseline" {
            collect_window_anomalies(
                tx_filter.as_deref(),
                &base_acc,
                &cmp_cur_acc,
                (base_mins, cur_mins),
                suspected_release.as_deref(),
                alloc_thresholds,
                &mut anomalies,
            );
        }

        let endpoint_movers = if tx_filter.is_none() {
            let mut movers = Vec::new();
            for (tx_name, cur_ep) in &per_tx_current {
                let prev_ep = per_tx_prev.get(tx_name);
                let tx_rows: Vec<&RollupSampleRow> = current_rows
                    .iter()
                    .copied()
                    .filter(|r| r.transaction_name == *tx_name)
                    .collect();
                let (ep_mode, b_ep, c_ep, b_m, c_m) = if let Some(p) = prev_ep
                    && p.count > 0
                {
                    (
                        "previous_window",
                        p.clone(),
                        cur_ep.clone(),
                        span_mins as f64,
                        span_mins as f64,
                    )
                } else if let Some((early, late, e_m, l_m)) = split_intra_window(&tx_rows) {
                    ("intra_window_split", early, late, e_m, l_m)
                } else {
                    continue;
                };

                let p95_pct = pct_change(b_ep.p95_ms(), c_ep.p95_ms());
                let rpm_pct = pct_change(b_ep.rpm(b_m), c_ep.rpm(c_m));
                let alloc_pct =
                    pct_change(b_ep.avg_allocations() as f64, c_ep.avg_allocations() as f64);
                let err_delta = round4(c_ep.error_rate() - b_ep.error_rate());

                collect_window_anomalies(
                    Some(tx_name),
                    &b_ep,
                    &c_ep,
                    (b_m, c_m),
                    suspected_release.as_deref(),
                    alloc_thresholds,
                    &mut anomalies,
                );

                let score = p95_pct.unwrap_or(0.0).abs()
                    + rpm_pct.unwrap_or(0.0).abs() * 0.5
                    + alloc_pct.unwrap_or(0.0).abs() * 0.5
                    + (err_delta.abs() * 1000.0);
                movers.push((
                    score,
                    json!({
                        "transaction": tx_name,
                        "mode": ep_mode,
                        "baseline_count": b_ep.count,
                        "baseline_estimated_count": b_ep.estimated_count(),
                        "current_count": c_ep.count,
                        "current_estimated_count": c_ep.estimated_count(),
                        "baseline_p95_ms": b_ep.p95_ms(),
                        "current_p95_ms": c_ep.p95_ms(),
                        "p95_change_pct": p95_pct,
                        "baseline_rpm": b_ep.rpm(b_m),
                        "current_rpm": c_ep.rpm(c_m),
                        "rpm_change_pct": rpm_pct,
                        "baseline_allocations": b_ep.avg_allocations(),
                        "current_allocations": c_ep.avg_allocations(),
                        "allocations_change_pct": alloc_pct,
                        "error_rate_delta": err_delta,
                    }),
                ));
            }
            movers.sort_by(|a, b| b.0.total_cmp(&a.0));
            movers.truncate(10);
            movers.into_iter().map(|(_, v)| v).collect::<Vec<_>>()
        } else {
            Vec::new()
        };

        Ok(json!({
            "project_id": q.project_id,
            "environment": q.environment,
            "transaction": tx_filter,
            "segment": effective_seg,
            "since_ms": q.since_ms,
            "until_ms": q.until_ms,
            "bucket_minutes": bucket_minutes,
            "summary": current_win.to_json(span_mins as f64),
            "comparison": comparison,
            "deploy_comparison": deploy_comparison,
            "deploys": window_deploys,
            "series": series,
            "endpoint_movers": endpoint_movers,
            "anomalies": anomalies,
        }))
    }

    fn load_trend_rows(
        &self,
        project_id: i64,
        environment: Option<&str>,
        transaction_name: Option<&str>,
        segment: Option<&str>,
        since_min: i64,
        until_min: i64,
    ) -> Result<Vec<RollupSampleRow>> {
        if let (Some(tx), Some(seg)) = (transaction_name, segment) {
            let mut stmt = self.conn.prepare(
                "SELECT transaction_name, bucket_minute, count, sum_duration_us, weighted_count, weighted_duration_us, histogram
                 FROM apm_segment_rollups_1m
                 WHERE project_id = ?1 AND transaction_name = ?2 AND segment = ?3
                   AND bucket_minute >= ?4 AND bucket_minute <= ?5
                   AND (?6 IS NULL OR environment = ?6)
                 ORDER BY bucket_minute ASC",
            )?;
            let rows = stmt
                .query_map(
                    params![project_id, tx, seg, since_min, until_min, environment],
                    |r| {
                        let cnt = r.get::<_, i64>(2)?.max(0) as u64;
                        let dur = r.get::<_, i64>(3)?.max(0) as u64;
                        let raw_wc = r.get::<_, f64>(4)?.max(0.0);
                        let wc = if raw_wc > 0.0 { raw_wc } else { cnt as f64 };
                        let wd = if raw_wc > 0.0 {
                            r.get::<_, f64>(5)?.max(0.0)
                        } else {
                            dur as f64
                        };
                        Ok(RollupSampleRow {
                            transaction_name: r.get(0)?,
                            bucket_minute: r.get(1)?,
                            count: cnt,
                            error_count: if seg == "error" { cnt } else { 0 },
                            n_plus_one_count: 0,
                            weighted_count: wc,
                            weighted_error_count: if seg == "error" { wc } else { 0.0 },
                            weighted_n_plus_one_count: 0.0,
                            weighted_duration_us: wd,
                            weighted_allocations: 0.0,
                            hist_blob: r.get(6)?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            return Ok(rows);
        }

        let mut stmt = self.conn.prepare(
            "SELECT transaction_name, bucket_minute, count, error_count, n_plus_one_count,
                    sum_duration_us, sum_allocations,
                    weighted_count, weighted_error_count, weighted_n_plus_one_count,
                    weighted_duration_us, weighted_allocations,
                    histogram
             FROM apm_rollups_1m
             WHERE project_id = ?1
               AND (?2 IS NULL OR transaction_name = ?2)
               AND bucket_minute >= ?3 AND bucket_minute <= ?4
               AND (?5 IS NULL OR environment = ?5)
             ORDER BY bucket_minute ASC",
        )?;
        let rows = stmt
            .query_map(
                params![
                    project_id,
                    transaction_name,
                    since_min,
                    until_min,
                    environment
                ],
                |r| {
                    let cnt = r.get::<_, i64>(2)?.max(0) as u64;
                    let err = r.get::<_, i64>(3)?.max(0) as u64;
                    let n1 = r.get::<_, i64>(4)?.max(0) as u64;
                    let dur = r.get::<_, i64>(5)?.max(0) as u64;
                    let allocs = r.get::<_, i64>(6)?.max(0) as u64;
                    let raw_wc = r.get::<_, f64>(7)?.max(0.0);
                    let wc = if raw_wc > 0.0 { raw_wc } else { cnt as f64 };
                    Ok(RollupSampleRow {
                        transaction_name: r.get(0)?,
                        bucket_minute: r.get(1)?,
                        count: cnt,
                        error_count: err,
                        n_plus_one_count: n1,
                        weighted_count: wc,
                        weighted_error_count: if raw_wc > 0.0 {
                            r.get::<_, f64>(8)?.max(0.0)
                        } else {
                            err as f64
                        },
                        weighted_n_plus_one_count: if raw_wc > 0.0 {
                            r.get::<_, f64>(9)?.max(0.0)
                        } else {
                            n1 as f64
                        },
                        weighted_duration_us: if raw_wc > 0.0 {
                            r.get::<_, f64>(10)?.max(0.0)
                        } else {
                            dur as f64
                        },
                        weighted_allocations: if raw_wc > 0.0 {
                            r.get::<_, f64>(11)?.max(0.0)
                        } else {
                            allocs as f64
                        },
                        hist_blob: r.get(12)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }
}

fn choose_bucket_minutes(span_mins: i64, requested: Option<i64>) -> i64 {
    let mut b = requested
        .filter(|&v| v > 0)
        .unwrap_or(match span_mins {
            0..=60 => 1,
            61..=360 => 5,
            361..=1440 => 15,
            1441..=4320 => 60,
            _ => 240,
        })
        .clamp(1, 1440);
    while (span_mins / b) > 120 && b < 1440 {
        b = (b * 2).min(1440);
    }
    b
}

fn split_intra_window(rows: &[&RollupSampleRow]) -> Option<(WindowAccum, WindowAccum, f64, f64)> {
    let min_m = rows.iter().map(|r| r.bucket_minute).min()?;
    let max_m = rows.iter().map(|r| r.bucket_minute).max()?;
    if max_m <= min_m {
        return None;
    }
    let split_m = min_m + ((max_m - min_m + 1) / 2);
    let mut early = WindowAccum::default();
    let mut late = WindowAccum::default();
    for r in rows {
        let target = if r.bucket_minute < split_m {
            &mut early
        } else {
            &mut late
        };
        target.record_row(r);
    }
    if early.count == 0 || late.count == 0 {
        return None;
    }
    let e_mins = (split_m - min_m).max(1) as f64;
    let l_mins = (max_m - split_m + 1).max(1) as f64;
    Some((early, late, e_mins, l_mins))
}

fn compute_deploy_comparison(rows: &[RollupSampleRow], deploys: &[Value]) -> Option<Value> {
    if deploys.is_empty() {
        return None;
    }
    let latest = deploys.first()?;
    let deployed_at_ms = latest["deployed_at_ms"].as_i64()?;
    let split_min = deployed_at_ms.div_euclid(60_000);
    let mut pre = WindowAccum::default();
    let mut post = WindowAccum::default();
    let mut pre_min_lo = i64::MAX;
    let mut post_min_hi = i64::MIN;

    for r in rows {
        if r.bucket_minute < split_min {
            pre_min_lo = pre_min_lo.min(r.bucket_minute);
            pre.record_row(r);
        } else {
            post_min_hi = post_min_hi.max(r.bucket_minute);
            post.record_row(r);
        }
    }
    if pre.count == 0 || post.count == 0 {
        return None;
    }
    let pre_mins = (split_min - pre_min_lo).max(1) as f64;
    let post_mins = (post_min_hi - split_min + 1).max(1) as f64;
    let prev_release = deploys.get(1).and_then(|d| d["release"].as_str());
    let cur_release = latest["release"].as_str().unwrap_or("unknown");

    Some(json!({
        "previous_release": prev_release,
        "current_release": cur_release,
        "deployed_at_ms": deployed_at_ms,
        "pre_deploy": pre.to_json(pre_mins),
        "post_deploy": post.to_json(post_mins),
        "p50_change_pct": pct_change(pre.p50_ms(), post.p50_ms()),
        "p95_change_pct": pct_change(pre.p95_ms(), post.p95_ms()),
        "rpm_change_pct": pct_change(pre.rpm(pre_mins), post.rpm(post_mins)),
        "allocations_change_pct": pct_change(pre.avg_allocations() as f64, post.avg_allocations() as f64),
        "error_rate_delta": round4(post.error_rate() - pre.error_rate()),
    }))
}

fn build_comparison_json(
    mode: &str,
    base: &WindowAccum,
    cur: &WindowAccum,
    base_mins: f64,
    cur_mins: f64,
) -> Value {
    json!({
        "mode": mode,
        "baseline": base.to_json(base_mins),
        "current": cur.to_json(cur_mins),
        "p50_change_pct": pct_change(base.p50_ms(), cur.p50_ms()),
        "p95_change_pct": pct_change(base.p95_ms(), cur.p95_ms()),
        "rpm_change_pct": pct_change(base.rpm(base_mins), cur.rpm(cur_mins)),
        "allocations_change_pct": pct_change(base.avg_allocations() as f64, cur.avg_allocations() as f64),
        "error_rate_delta": round4(cur.error_rate() - base.error_rate()),
    })
}

fn collect_window_anomalies(
    tx_name: Option<&str>,
    base: &WindowAccum,
    cur: &WindowAccum,
    (base_mins, cur_mins): (f64, f64),
    suspected_release: Option<&str>,
    (alloc_warn, alloc_critical): (u64, u64),
    out: &mut Vec<Value>,
) {
    let scope = tx_name.unwrap_or("project");
    if let Some(p95_pct) = pct_change(base.p95_ms(), cur.p95_ms())
        && cur.count >= 3
        && cur.p95_ms() >= 25.0
        && p95_pct >= 50.0
    {
        let severity = if p95_pct >= 150.0 || cur.p95_ms() >= 500.0 {
            "critical"
        } else {
            "warning"
        };
        out.push(json!({
            "kind": "latency_regression",
            "severity": severity,
            "scope": scope,
            "transaction": tx_name,
            "baseline_p95_ms": base.p95_ms(),
            "current_p95_ms": cur.p95_ms(),
            "change_pct": p95_pct,
            "suspected_release": suspected_release,
            "detail": format!("p95 latency increased from {:.1}ms to {:.1}ms (+{:.1}%)", base.p95_ms(), cur.p95_ms(), p95_pct),
        }));
    }

    if let Some(rpm_pct) = pct_change(base.rpm(base_mins), cur.rpm(cur_mins))
        && cur.count >= 10
        && rpm_pct >= 100.0
    {
        out.push(json!({
            "kind": "traffic_surge",
            "severity": if rpm_pct >= 250.0 { "critical" } else { "warning" },
            "scope": scope,
            "transaction": tx_name,
            "baseline_rpm": base.rpm(base_mins),
            "current_rpm": cur.rpm(cur_mins),
            "change_pct": rpm_pct,
            "suspected_release": suspected_release,
            "detail": format!("Throughput surged from {:.1} to {:.1} RPM (+{:.1}%)", base.rpm(base_mins), cur.rpm(cur_mins), rpm_pct),
        }));
    }

    let err_delta = round4(cur.error_rate() - base.error_rate());
    if cur.error_count >= 2 && err_delta >= 0.05 {
        out.push(json!({
            "kind": "error_spike",
            "severity": if cur.error_rate() >= 0.20 { "critical" } else { "warning" },
            "scope": scope,
            "transaction": tx_name,
            "baseline_error_rate": base.error_rate(),
            "current_error_rate": cur.error_rate(),
            "error_rate_delta": err_delta,
            "suspected_release": suspected_release,
            "detail": format!("Error rate rose from {:.1}% to {:.1}%", base.error_rate() * 100.0, cur.error_rate() * 100.0),
        }));
    }

    if let Some(alloc_pct) = pct_change(base.avg_allocations() as f64, cur.avg_allocations() as f64)
        && alloc_warn > 0
        && cur.avg_allocations() >= alloc_warn
        && alloc_pct >= 50.0
    {
        out.push(json!({
            "kind": "allocation_regression",
            "severity": if alloc_critical > 0 && cur.avg_allocations() >= alloc_critical { "critical" } else { "warning" },
            "scope": scope,
            "transaction": tx_name,
            "baseline_allocations": base.avg_allocations(),
            "current_allocations": cur.avg_allocations(),
            "change_pct": alloc_pct,
            "suspected_release": suspected_release,
            "detail": format!("Mean allocations rose from {} to {} (+{:.1}%)", base.avg_allocations(), cur.avg_allocations(), alloc_pct),
        }));
    }
}

fn pct_change(baseline: f64, current: f64) -> Option<f64> {
    if baseline <= 0.0 {
        None
    } else {
        Some(round2(((current - baseline) / baseline) * 100.0))
    }
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round4(v: f64) -> f64 {
    (v * 10000.0).round() / 10000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::apm::{ApmFlushBatch, ApmRollupDelta, DeployActivityDelta, RecordDeployInput};

    fn make_rollup(
        tx: &str,
        minute: i64,
        count: u64,
        err_count: u64,
        dur_us_each: u64,
        alloc_each: u64,
    ) -> ApmRollupDelta {
        let mut hist = LatencyHistogram::default();
        for _ in 0..count {
            hist.record_us(dur_us_each);
        }
        ApmRollupDelta {
            project_id: 1,
            environment: "production".into(),
            transaction_name: tx.into(),
            handler_name: None,
            route_name: None,
            op: "http.server".into(),
            platform: "ruby".into(),
            bucket_minute: minute,
            count,
            error_count: err_count,
            n_plus_one_count: 0,
            sum_duration_us: dur_us_each * count,
            sum_db_us: (dur_us_each / 2) * count,
            sum_view_us: 0,
            sum_cache_us: 0,
            sum_http_us: 0,
            sum_app_us: (dur_us_each / 2) * count,
            sum_allocations: alloc_each * count,
            approx_alloc_count: 0,
            sum_gc_us: 0,
            weighted_count: count as f64,
            weighted_error_count: err_count as f64,
            weighted_n_plus_one_count: 0.0,
            weighted_duration_us: (dur_us_each * count) as f64,
            weighted_db_us: ((dur_us_each / 2) * count) as f64,
            weighted_view_us: 0.0,
            weighted_cache_us: 0.0,
            weighted_http_us: 0.0,
            weighted_app_us: ((dur_us_each / 2) * count) as f64,
            weighted_allocations: (alloc_each * count) as f64,
            weighted_gc_us: 0.0,
            histogram: hist,
        }
    }

    #[test]
    fn trends_detect_post_deploy_latency_and_allocation_regression_and_surge() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let m0 = 29_400_000_i64; // aligned epoch minute

        store
            .record_deploy(&RecordDeployInput {
                project_id: 1,
                environment: "production".into(),
                release_name: "app@1.0.0".into(),
                deployed_at_ms: Some((m0 - 15) * 60_000),
                git_sha: Some("1111111aaaa".into()),
                description: Some("Baseline release".into()),
            })
            .unwrap();
        store
            .record_deploy(&RecordDeployInput {
                project_id: 1,
                environment: "production".into(),
                release_name: "app@1.1.0".into(),
                deployed_at_ms: Some((m0 - 4) * 60_000),
                git_sha: Some("2222222bbbb".into()),
                description: Some("Added presenter N+1".into()),
            })
            .unwrap();

        let batch = ApmFlushBatch {
            rollups: vec![
                make_rollup("OrdersController#show", m0 - 12, 5, 0, 20_000, 1_000),
                make_rollup("OrdersController#show", m0 - 2, 20, 4, 220_000, 18_000),
            ],
            deploys: vec![DeployActivityDelta {
                project_id: 1,
                environment: "production".into(),
                release_name: "app@1.1.0".into(),
                first_seen_ms: (m0 - 4) * 60_000,
                last_seen_ms: (m0 - 1) * 60_000,
                tx_count: 20,
                error_count: 4,
            }],
            ..Default::default()
        };
        let stats = store.flush_apm_batch(&batch).unwrap();
        assert_eq!(stats.rollups_written, 2);

        let trends = store
            .apm_latency_trends(&LatencyTrendsQuery {
                project_id: 1,
                environment: Some("production".into()),
                transaction_name: None,
                segment: None,
                since_ms: (m0 - 20) * 60_000,
                until_ms: m0 * 60_000,
                bucket_minutes: Some(5),
            })
            .unwrap();

        assert_eq!(trends["comparison"]["mode"], "intra_window_split");
        assert!(trends["comparison"]["p95_change_pct"].as_f64().unwrap() > 100.0);
        assert_eq!(trends["deploy_comparison"]["current_release"], "app@1.1.0");
        assert_eq!(trends["deploy_comparison"]["previous_release"], "app@1.0.0");

        let kinds: Vec<&str> = trends["anomalies"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|a| a["kind"].as_str())
            .collect();
        assert!(kinds.contains(&"latency_regression"));
        assert!(kinds.contains(&"traffic_surge"));
        assert!(kinds.contains(&"error_spike"));
        assert!(kinds.contains(&"allocation_regression"));
        assert_eq!(
            trends["endpoint_movers"][0]["transaction"],
            "OrdersController#show"
        );

        // Verify high-allocation performance issue was created automatically.
        let perf_issues = store
            .issues_filtered(&crate::IssueListQuery {
                project_id: Some(1),
                status: None,
                category: Some("performance".into()),
                limit: 10,
                offset: 0,
            })
            .unwrap();
        assert!(perf_issues["items"].as_array().unwrap().iter().any(|i| {
            i["title"]
                .as_str()
                .unwrap_or("")
                .contains("High Memory Allocations")
        }));

        assert_eq!(
            crate::apm::infer_git_sha_from_release("web@deadbeef12").as_deref(),
            Some("deadbeef12")
        );
        assert_eq!(crate::apm::infer_git_sha_from_release("web@1.0.0"), None);
        assert_eq!(
            crate::apm::infer_git_sha_from_release("rails-shop@0.9.0-gdeadbeef").as_deref(),
            Some("deadbeef")
        );
        assert_eq!(
            crate::apm::infer_git_sha_from_release("rails-shop@1.0.0+deadbeef").as_deref(),
            Some("deadbeef")
        );
    }
}
