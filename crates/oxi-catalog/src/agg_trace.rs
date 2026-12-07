//! Cross-request Skylight-style Aggregate Trace Tree with latency percentile
//! slicing (`fastest` / `slowest` / `full`), automatic Rack middleware chain
//! collapsing, consecutive sibling folding, `#node_id` subtree drill-down,
//! and multi-frame `call_stack` preservation.

use crate::Store;
use anyhow::{Context, Result, bail};
use rusqlite::params;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Write as _,
};

const MAX_CANDIDATE_TRACES: usize = 120;

#[derive(Clone, Debug)]
pub struct AggregateTraceOptions {
    pub latency_range: String,
    pub node_id: Option<usize>,
    pub depth: usize,
}

impl Default for AggregateTraceOptions {
    fn default() -> Self {
        Self {
            latency_range: "full".to_owned(),
            node_id: None,
            depth: 2,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TraceNodeDetailQuery {
    pub project_id: i64,
    pub environment: Option<String>,
    pub transaction_name: String,
    pub segment: Option<String>,
    pub latency_range: String,
    pub node_id: usize,
    pub since_ms: i64,
    pub until_ms: i64,
}

struct StoredTraceRow {
    event_id: String,
    op: String,
    duration_us: u64,
    allocations: u64,
    sample_reason: String,
    sample_weight: f64,
    payload_zstd: Vec<u8>,
}

#[derive(Clone, Debug)]
struct RawTreeNode {
    category: String,
    op: String,
    label: String,
    description: String,
    dur_us: u64,
    self_us: u64,
    allocations: u64,
    reps: u64,
    is_n_plus_one: bool,
    hidden_by_default: bool,
    source_location: Option<String>,
    call_stack: Vec<String>,
    children: Vec<RawTreeNode>,
}

struct AggNode {
    node_id: usize,
    parent_id: Option<usize>,
    category: String,
    op: String,
    label: String,
    description: String,
    hidden_by_default: bool,
    occurrence_count: usize,
    weighted_occurrences: f64,
    weighted_dur_us: f64,
    weighted_self_us: f64,
    weighted_allocations: f64,
    weighted_reps: f64,
    max_reps: u64,
    n_plus_one_occurrences: usize,
    source_location: Option<String>,
    call_stack: Vec<String>,
    children: Vec<AggNode>,
}

struct BuiltAggregate {
    root: AggNode,
    total_nodes: usize,
    candidate_count: usize,
    selected_count: usize,
    total_weight: f64,
    sample_reasons: BTreeMap<String, usize>,
    p50_sample_ms: f64,
    p95_sample_ms: f64,
    latency_range: String,
}

impl Store {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn compute_aggregate_trace(
        &self,
        q: &crate::apm::EndpointDetailQuery,
        base_transaction: &str,
        segment: Option<&str>,
        opts: &AggregateTraceOptions,
    ) -> Result<Value> {
        self.compute_aggregate_trace_with_population(q, base_transaction, segment, opts, (0, 0))
    }

    pub(crate) fn compute_aggregate_trace_with_population(
        &self,
        q: &crate::apm::EndpointDetailQuery,
        base_transaction: &str,
        segment: Option<&str>,
        opts: &AggregateTraceOptions,
        population: (u64, u64),
    ) -> Result<Value> {
        let agg = self.load_and_merge_traces(
            q.project_id,
            base_transaction,
            q.environment.as_deref(),
            segment,
            q.since_ms,
            q.until_ms,
            &opts.latency_range,
        )?;
        let Some(built) = agg else {
            return Ok(json!({
                "latency_range": normalize_latency_range(&opts.latency_range),
                "pinned_until_ms": q.until_ms,
                "population_count": population.0,
                "population_estimated_count": population.1.max(population.0),
                "candidate_trace_count": 0,
                "trace_count": 0,
                "weighted_trace_count": 0.0,
                "sample_reasons": {},
                "total_nodes": 0,
                "tree_text": "No sampled traces available in this window.",
                "nodes": [],
                "issues": [],
            }));
        };
        let pop_count = population.0.max(built.candidate_count as u64);
        let pop_est = population
            .1
            .max(built.total_weight.round() as u64)
            .max(pop_count);
        render_aggregate_json(
            &built,
            base_transaction,
            segment,
            q.until_ms,
            opts,
            self.high_allocations_warn,
            (pop_count, pop_est),
        )
    }

    pub fn apm_endpoint_trace_node(&self, q: &TraceNodeDetailQuery) -> Result<Option<Value>> {
        let (mut base_tx, inline_seg) =
            oxi_ingest::dialect::split_inline_segment(&q.transaction_name);
        let eff_seg = q
            .segment
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(inline_seg.as_deref());
        let since_min = q.since_ms.div_euclid(60_000);
        let until_min = q.until_ms.div_euclid(60_000);
        if let Some(resolved) = self.resolve_transaction_alias(
            q.project_id,
            &base_tx,
            since_min,
            until_min,
            q.environment.as_deref(),
        )? {
            base_tx = resolved;
        }
        let Some(built) = self.load_and_merge_traces(
            q.project_id,
            &base_tx,
            q.environment.as_deref(),
            eff_seg,
            q.since_ms,
            q.until_ms,
            &q.latency_range,
        )?
        else {
            return Ok(None);
        };
        let Some(node) = find_node_by_id(&built.root, q.node_id) else {
            return Ok(None);
        };
        let total_weight = built.total_weight.max(1e-9);
        let root_avg_us = (built.root.weighted_dur_us / total_weight).max(1.0);
        let w_occ = node.weighted_occurrences.max(1e-9);
        let avg_dur_ms = round2((node.weighted_dur_us / total_weight) / 1000.0);
        let avg_self_ms = round2((node.weighted_self_us / total_weight) / 1000.0);
        let avg_when_present_ms = round2((node.weighted_dur_us / w_occ) / 1000.0);
        let occ_pct = round2(((node.weighted_occurrences / total_weight) * 100.0).min(100.0));
        let pct_of_trace = round2(((node.weighted_dur_us / total_weight) / root_avg_us) * 100.0);
        let avg_reps = round2(node.weighted_reps / w_occ);
        let avg_allocations = (node.weighted_allocations / total_weight).round() as u64;

        let mut summary = String::new();
        let _ = writeln!(summary, "Node #{} — {}", node.node_id, node.label);
        let _ = writeln!(
            summary,
            "Endpoint: {} ({})",
            base_tx,
            eff_seg.unwrap_or("all")
        );
        let _ = writeln!(
            summary,
            "Latency range: {} ({} sampled traces, weight {:.1})",
            built.latency_range, built.selected_count, built.total_weight
        );
        let _ = writeln!(summary, "Category: {} | Op: {}", node.category, node.op);
        let _ = writeln!(
            summary,
            "Duration: {}ms avg total ({}ms avg self, {}ms when present)",
            avg_dur_ms, avg_self_ms, avg_when_present_ms
        );
        let _ = writeln!(
            summary,
            "Occurrence: {}% ({} / {} traces)",
            occ_pct, node.occurrence_count, built.selected_count
        );
        if node.max_reps > 1 {
            let _ = writeln!(
                summary,
                "Repetitions: avg {}x, max {}x",
                avg_reps, node.max_reps
            );
        }
        if !node.description.is_empty() && node.description != node.label {
            let _ = writeln!(summary, "\nDescription:\n  {}", node.description);
        }
        if !node.call_stack.is_empty() {
            let _ = writeln!(summary, "\nCall stack:");
            for f in &node.call_stack {
                let _ = writeln!(summary, "  {f}");
            }
        }

        Ok(Some(json!({
            "node_id": node.node_id,
            "parent_id": node.parent_id,
            "endpoint": base_tx,
            "segment": eff_seg,
            "latency_range": built.latency_range,
            "pinned_until_ms": q.until_ms,
            "trace_count": built.selected_count,
            "weighted_trace_count": round2(built.total_weight),
            "occurrence_count": node.occurrence_count,
            "occurrence_pct": occ_pct,
            "category": node.category,
            "op": node.op,
            "label": node.label,
            "description": node.description,
            "avg_duration_ms": avg_dur_ms,
            "avg_self_ms": avg_self_ms,
            "avg_when_present_ms": avg_when_present_ms,
            "pct_of_trace": pct_of_trace,
            "avg_reps": avg_reps,
            "max_reps": node.max_reps,
            "avg_allocations": avg_allocations,
            "is_n_plus_one": node.n_plus_one_occurrences > 0,
            "source_location": node.source_location,
            "call_stack": node.call_stack,
            "summary_text": summary.trim_end(),
        })))
    }

    #[allow(clippy::too_many_arguments)]
    fn load_and_merge_traces(
        &self,
        project_id: i64,
        base_transaction: &str,
        environment: Option<&str>,
        segment: Option<&str>,
        since_ms: i64,
        until_ms: i64,
        latency_range: &str,
    ) -> Result<Option<BuiltAggregate>> {
        let range = normalize_latency_range(latency_range);
        let mut stmt = self.conn.prepare(
            "SELECT event_id, op, duration_us, allocations, sample_reason, sample_weight, payload_zstd
             FROM apm_traces
             WHERE project_id = ?1 AND transaction_name = ?2
               AND timestamp_ms >= ?3 AND timestamp_ms <= ?4
               AND (?5 IS NULL OR environment = ?5)
               AND (?6 IS NULL OR segment = ?6)
             ORDER BY timestamp_ms DESC
             LIMIT ?7",
        )?;
        let mut rows: Vec<StoredTraceRow> = stmt
            .query_map(
                params![
                    project_id,
                    base_transaction,
                    since_ms,
                    until_ms,
                    environment,
                    segment,
                    MAX_CANDIDATE_TRACES as i64
                ],
                |r| {
                    let raw_w = r.get::<_, f64>(5)?;
                    let sample_weight = if raw_w.is_finite() && raw_w > 0.0 {
                        raw_w
                    } else {
                        1.0
                    };
                    Ok(StoredTraceRow {
                        event_id: r.get(0)?,
                        op: r.get(1)?,
                        duration_us: r.get::<_, i64>(2)?.max(0) as u64,
                        allocations: r.get::<_, i64>(3)?.max(0) as u64,
                        sample_reason: r.get(4)?,
                        sample_weight,
                        payload_zstd: r.get(6)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        if rows.is_empty() {
            return Ok(None);
        }
        rows.sort_by(|a, b| {
            a.duration_us
                .cmp(&b.duration_us)
                .then_with(|| a.event_id.cmp(&b.event_id))
        });

        let candidate_count = rows.len();
        let p50_sample_ms = round2(weighted_quantile_us(&rows, 0.50) as f64 / 1000.0);
        let p95_sample_ms = round2(weighted_quantile_us(&rows, 0.95) as f64 / 1000.0);

        let slice = select_latency_slice(&rows, range);
        let mut per_trace_trees = Vec::with_capacity(slice.len());
        let mut sample_reasons: BTreeMap<String, usize> = BTreeMap::new();
        let mut total_weight = 0.0;
        for row in slice {
            if let Ok(tree) = build_single_trace_tree(row, base_transaction) {
                *sample_reasons.entry(row.sample_reason.clone()).or_insert(0) += 1;
                total_weight += row.sample_weight;
                per_trace_trees.push((tree, row.sample_weight));
            }
        }
        if per_trace_trees.is_empty() {
            return Ok(None);
        }

        let mut root = merge_raw_trees(&per_trace_trees);
        let total_nodes = assign_node_ids(&mut root, None, &mut 0);
        Ok(Some(BuiltAggregate {
            root,
            total_nodes,
            candidate_count,
            selected_count: per_trace_trees.len(),
            total_weight,
            sample_reasons,
            p50_sample_ms,
            p95_sample_ms,
            latency_range: range.to_owned(),
        }))
    }
}

pub fn normalize_latency_range(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "fastest" => "fastest",
        "slowest" => "slowest",
        _ => "full",
    }
}

fn weighted_quantile_us(rows: &[StoredTraceRow], q: f64) -> u64 {
    let total_w: f64 = rows.iter().map(|r| r.sample_weight).sum();
    if total_w <= 0.0 || rows.is_empty() {
        return 0;
    }
    let target = total_w * q.clamp(0.0, 1.0);
    let mut cum = 0.0;
    for r in rows {
        cum += r.sample_weight;
        if cum >= target {
            return r.duration_us;
        }
    }
    rows.last().map_or(0, |r| r.duration_us)
}

fn index_at_cum_weight(rows: &[StoredTraceRow], target: f64, strict_gt: bool) -> usize {
    let mut cum = 0.0;
    for (i, r) in rows.iter().enumerate() {
        cum += r.sample_weight;
        if (strict_gt && cum > target) || (!strict_gt && cum >= target) {
            return i;
        }
    }
    rows.len().saturating_sub(1)
}

fn select_latency_slice<'a>(rows: &'a [StoredTraceRow], range: &str) -> &'a [StoredTraceRow] {
    let n = rows.len();
    if n <= 1 {
        return rows;
    }
    let total_w: f64 = rows.iter().map(|r| r.sample_weight).sum();
    match range {
        "fastest" => {
            let hi = (index_at_cum_weight(rows, total_w * 0.30, false) + 1).clamp(1, n);
            &rows[..hi]
        }
        "slowest" => {
            if n >= 20 || total_w >= 20.0 {
                let lo = index_at_cum_weight(rows, total_w * 0.70, true).min(n - 1);
                let hi = (index_at_cum_weight(rows, total_w * 0.95, false) + 1).clamp(lo + 1, n);
                &rows[lo..hi]
            } else {
                let lo = index_at_cum_weight(rows, total_w * 0.70, true).min(n - 1);
                &rows[lo..n]
            }
        }
        _ => {
            if n >= 20 || total_w >= 20.0 {
                let hi = (index_at_cum_weight(rows, total_w * 0.95, false) + 1).clamp(1, n);
                &rows[..hi]
            } else {
                rows
            }
        }
    }
}

struct ParsedSpan {
    parent_span_id: Option<String>,
    category: String,
    op: String,
    label: String,
    description: String,
    is_sql: bool,
    start_us: i64,
    dur_us: u64,
    allocations: u64,
    source_location: Option<String>,
    call_stack: Vec<String>,
}

fn build_single_trace_tree(row: &StoredTraceRow, base_tx: &str) -> Result<RawTreeNode> {
    let payload =
        crate::apm::decompress_zstd_json(&row.payload_zstd).context("decompress trace payload")?;
    let raw_spans = payload["spans"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let root_span_id = payload
        .pointer("/contexts/trace/span_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    let tx_start_us = payload
        .get("start_timestamp")
        .and_then(span_timestamp_us)
        .unwrap_or(0);
    let mut parsed = Vec::with_capacity(raw_spans.len().min(512));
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
        let raw_desc = s["description"].as_str().unwrap_or("").trim().to_owned();
        let explicit_cat = s["data"]["oxiscope.category"].as_str();
        let db_system = s["data"]["db.system"]
            .as_str()
            .or_else(|| s["data"]["db.system.name"].as_str());
        let category =
            oxi_ingest::dialect::classify_span_category(explicit_cat, &op, &raw_desc, db_system)
                .as_str();
        let is_sql = oxi_ingest::dialect::is_sql_query_span(&op, db_system);
        let description = if is_sql {
            oxi_ingest::apm::normalize_sql(&raw_desc)
        } else {
            raw_desc.clone()
        };
        let label = format_span_label(category, &op, &description, is_sql);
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
        let span_allocs = s["data"]
            .as_object()
            .and_then(oxi_ingest::dialect::extract_allocations_from_json_map)
            .unwrap_or(0);
        let pos = parsed.len();
        id_to_idx.insert(sid, pos);
        parsed.push(ParsedSpan {
            parent_span_id: parent,
            category: category.to_owned(),
            op,
            label,
            description,
            is_sql,
            start_us: s_us,
            dur_us: (e_us - s_us) as u64,
            allocations: span_allocs,
            source_location,
            call_stack,
        });
    }

    let mut children_map: HashMap<Option<usize>, Vec<usize>> = HashMap::new();
    for (idx, sp) in parsed.iter().enumerate() {
        let parent_idx = sp.parent_span_id.as_deref().and_then(|pid| {
            if !root_span_id.is_empty() && pid == root_span_id {
                None
            } else {
                id_to_idx.get(pid).copied().filter(|&p| p != idx)
            }
        });
        children_map.entry(parent_idx).or_default().push(idx);
    }
    for list in children_map.values_mut() {
        list.sort_by_key(|&i| parsed[i].start_us);
    }

    let mut visited = HashSet::with_capacity(parsed.len());
    let children = collapse_middleware_chains(build_raw_children(
        None,
        &parsed,
        &children_map,
        &mut visited,
        0,
    ));
    let child_sum: u64 = children.iter().map(|c| c.dur_us).sum();

    Ok(RawTreeNode {
        category: "api".to_owned(),
        op: row.op.clone(),
        label: base_tx.to_owned(),
        description: base_tx.to_owned(),
        dur_us: row.duration_us,
        self_us: row.duration_us.saturating_sub(child_sum),
        allocations: row.allocations,
        reps: 1,
        is_n_plus_one: false,
        hidden_by_default: false,
        source_location: None,
        call_stack: Vec::new(),
        children,
    })
}

fn build_raw_children(
    parent: Option<usize>,
    parsed: &[ParsedSpan],
    children_map: &HashMap<Option<usize>, Vec<usize>>,
    visited: &mut HashSet<usize>,
    depth: usize,
) -> Vec<RawTreeNode> {
    if depth > 24 {
        return Vec::new();
    }
    let Some(list) = children_map.get(&parent) else {
        return Vec::new();
    };
    let mut raw_nodes = Vec::new();
    let mut i = 0usize;
    while i < list.len() {
        let idx = list[i];
        if !visited.insert(idx) {
            i += 1;
            continue;
        }
        let sp = &parsed[idx];
        let sub_list = children_map.get(&Some(idx));
        let has_kids = sub_list.is_some_and(|c| !c.is_empty());

        if !has_kids {
            // Fold consecutive identical sibling leaves (e.g. N+1 SQL).
            let mut sum_dur = sp.dur_us;
            let mut sum_allocs = sp.allocations;
            let mut reps = 1u64;
            let mut best_stack = sp.call_stack.clone();
            let mut best_src = sp.source_location.clone();
            let mut j = i + 1;
            while j < list.len() {
                let nidx = list[j];
                let n_has_kids = children_map.get(&Some(nidx)).is_some_and(|c| !c.is_empty());
                if !n_has_kids
                    && parsed[nidx].op == sp.op
                    && parsed[nidx].description == sp.description
                    && visited.insert(nidx)
                {
                    reps += 1;
                    sum_dur = sum_dur.saturating_add(parsed[nidx].dur_us);
                    sum_allocs = sum_allocs.saturating_add(parsed[nidx].allocations);
                    if parsed[nidx].call_stack.len() > best_stack.len() {
                        best_stack = parsed[nidx].call_stack.clone();
                        best_src = parsed[nidx].source_location.clone();
                    }
                    j += 1;
                } else {
                    break;
                }
            }
            raw_nodes.push(RawTreeNode {
                category: sp.category.clone(),
                op: sp.op.clone(),
                label: sp.label.clone(),
                description: sp.description.clone(),
                dur_us: sum_dur,
                self_us: sum_dur,
                allocations: sum_allocs,
                reps,
                is_n_plus_one: sp.is_sql && reps >= 5 && (sum_dur >= 2_000 || reps >= 10),
                hidden_by_default: false,
                source_location: best_src,
                call_stack: best_stack,
                children: Vec::new(),
            });
            i = j;
            continue;
        }

        let kids = build_raw_children(Some(idx), parsed, children_map, visited, depth + 1);
        let child_sum: u64 = kids.iter().map(|c| c.dur_us).sum();
        raw_nodes.push(RawTreeNode {
            category: sp.category.clone(),
            op: sp.op.clone(),
            label: sp.label.clone(),
            description: sp.description.clone(),
            dur_us: sp.dur_us,
            self_us: sp.dur_us.saturating_sub(child_sum),
            allocations: sp.allocations,
            reps: 1,
            is_n_plus_one: false,
            hidden_by_default: false,
            source_location: sp.source_location.clone(),
            call_stack: sp.call_stack.clone(),
            children: kids,
        });
        i += 1;
    }

    raw_nodes
}

fn collapse_middleware_chains(nodes: Vec<RawTreeNode>) -> Vec<RawTreeNode> {
    nodes
        .into_iter()
        .map(|mut node| {
            // Collapse top-down BEFORE recursing into children so all consecutive
            // pass-through middleware layers merge into a single `{k} middleware layers` node.
            if node.category == "mw" && node.op != "middleware.chain" && node.children.len() == 1 {
                let mut chain_labels = vec![node.label.clone()];
                let mut chain_self = node.self_us;
                let mut chain_allocs = node.allocations;
                let top_dur = node.dur_us;
                let mut mw_layers = vec![RawTreeNode {
                    category: "mw".to_owned(),
                    op: node.op.clone(),
                    label: node.label.clone(),
                    description: node.description.clone(),
                    dur_us: node.dur_us,
                    self_us: node.self_us,
                    allocations: node.allocations,
                    reps: 1,
                    is_n_plus_one: false,
                    hidden_by_default: true,
                    source_location: node.source_location.clone(),
                    call_stack: node.call_stack.clone(),
                    children: Vec::new(),
                }];

                let mut cur = node.children.pop().unwrap();
                while cur.category == "mw"
                    && cur.op != "middleware.chain"
                    && cur.children.len() == 1
                {
                    chain_labels.push(cur.label.clone());
                    chain_self = chain_self.saturating_add(cur.self_us);
                    chain_allocs = chain_allocs.saturating_add(cur.allocations);
                    mw_layers.push(RawTreeNode {
                        category: "mw".to_owned(),
                        op: cur.op.clone(),
                        label: cur.label.clone(),
                        description: cur.description.clone(),
                        dur_us: cur.dur_us,
                        self_us: cur.self_us,
                        allocations: cur.allocations,
                        reps: 1,
                        is_n_plus_one: false,
                        hidden_by_default: true,
                        source_location: cur.source_location.clone(),
                        call_stack: cur.call_stack.clone(),
                        children: Vec::new(),
                    });
                    cur = cur.children.pop().unwrap();
                }

                let mut collapsed_tail = collapse_middleware_chains(vec![cur]);
                let tail = collapsed_tail.pop().unwrap();
                if mw_layers.len() >= 2 {
                    let count = mw_layers.len();
                    mw_layers.push(tail);
                    return RawTreeNode {
                        category: "mw".to_owned(),
                        op: "middleware.chain".to_owned(),
                        label: format!("{count} middleware layers"),
                        description: chain_labels.join(" -> "),
                        dur_us: top_dur,
                        self_us: chain_self,
                        allocations: chain_allocs,
                        reps: 1,
                        is_n_plus_one: false,
                        hidden_by_default: false,
                        source_location: None,
                        call_stack: Vec::new(),
                        children: mw_layers,
                    };
                }
                node.children.push(tail);
                return node;
            }
            node.children = collapse_middleware_chains(node.children);
            node
        })
        .collect()
}

fn merge_raw_trees(trees: &[(RawTreeNode, f64)]) -> AggNode {
    let first = &trees[0].0;
    let mut agg = AggNode {
        node_id: 0,
        parent_id: None,
        category: first.category.clone(),
        op: first.op.clone(),
        label: first.label.clone(),
        description: first.description.clone(),
        hidden_by_default: false,
        occurrence_count: 0,
        weighted_occurrences: 0.0,
        weighted_dur_us: 0.0,
        weighted_self_us: 0.0,
        weighted_allocations: 0.0,
        weighted_reps: 0.0,
        max_reps: 0,
        n_plus_one_occurrences: 0,
        source_location: first.source_location.clone(),
        call_stack: first.call_stack.clone(),
        children: Vec::new(),
    };
    for (t, w) in trees {
        merge_into_agg(&mut agg, t, *w);
    }
    agg
}

fn merge_into_agg(dst: &mut AggNode, src: &RawTreeNode, weight: f64) {
    let w = if weight.is_finite() && weight > 0.0 {
        weight
    } else {
        1.0
    };
    dst.occurrence_count += 1;
    dst.weighted_occurrences += w;
    dst.weighted_dur_us += (src.dur_us as f64) * w;
    dst.weighted_self_us += (src.self_us as f64) * w;
    dst.weighted_allocations += (src.allocations as f64) * w;
    dst.weighted_reps += (src.reps as f64) * w;
    dst.max_reps = dst.max_reps.max(src.reps);
    if src.is_n_plus_one {
        dst.n_plus_one_occurrences += 1;
    }
    if src.call_stack.len() > dst.call_stack.len() {
        dst.call_stack = src.call_stack.clone();
        dst.source_location = src.source_location.clone();
    } else if dst.source_location.is_none() && src.source_location.is_some() {
        dst.source_location = src.source_location.clone();
    }

    let mut key_counts: HashMap<(&str, &str, &str, bool), usize> = HashMap::new();
    for child in &src.children {
        let base_key = (
            child.category.as_str(),
            child.op.as_str(),
            child.label.as_str(),
            child.hidden_by_default,
        );
        let ordinal = {
            let entry = key_counts.entry(base_key).or_insert(0);
            let cur = *entry;
            *entry += 1;
            cur
        };

        let existing_idx = find_nth_matching_child(&dst.children, base_key, ordinal);
        if let Some(pos) = existing_idx {
            merge_into_agg(&mut dst.children[pos], child, w);
        } else {
            let mut created = AggNode {
                node_id: 0,
                parent_id: None,
                category: child.category.clone(),
                op: child.op.clone(),
                label: child.label.clone(),
                description: child.description.clone(),
                hidden_by_default: child.hidden_by_default,
                occurrence_count: 0,
                weighted_occurrences: 0.0,
                weighted_dur_us: 0.0,
                weighted_self_us: 0.0,
                weighted_allocations: 0.0,
                weighted_reps: 0.0,
                max_reps: 0,
                n_plus_one_occurrences: 0,
                source_location: child.source_location.clone(),
                call_stack: child.call_stack.clone(),
                children: Vec::new(),
            };
            merge_into_agg(&mut created, child, w);
            dst.children.push(created);
        }
    }
}

fn find_nth_matching_child(
    children: &[AggNode],
    key: (&str, &str, &str, bool),
    ordinal: usize,
) -> Option<usize> {
    let mut seen = 0usize;
    for (i, c) in children.iter().enumerate() {
        if (
            c.category.as_str(),
            c.op.as_str(),
            c.label.as_str(),
            c.hidden_by_default,
        ) == key
        {
            if seen == ordinal {
                return Some(i);
            }
            seen += 1;
        }
    }
    None
}

fn assign_node_ids(node: &mut AggNode, parent_id: Option<usize>, next_id: &mut usize) -> usize {
    let my_id = *next_id;
    *next_id += 1;
    node.node_id = my_id;
    node.parent_id = parent_id;
    let mut count = 1usize;
    for child in &mut node.children {
        count += assign_node_ids(child, Some(my_id), next_id);
    }
    count
}

fn find_node_by_id(node: &AggNode, target_id: usize) -> Option<&AggNode> {
    if node.node_id == target_id {
        return Some(node);
    }
    for c in &node.children {
        if let Some(found) = find_node_by_id(c, target_id) {
            return Some(found);
        }
    }
    None
}

fn render_aggregate_json(
    built: &BuiltAggregate,
    base_tx: &str,
    segment: Option<&str>,
    pinned_until_ms: i64,
    opts: &AggregateTraceOptions,
    high_alloc_warn: u64,
    (pop_count, pop_est): (u64, u64),
) -> Result<Value> {
    let max_depth = opts.depth.clamp(1, 6);
    let root_node = match opts.node_id {
        Some(target_id) => find_node_by_id(&built.root, target_id)
            .ok_or_else(|| anyhow::anyhow!("trace node_id #{target_id} not found"))?,
        None => &built.root,
    };

    let reveal_hidden_direct_kids = opts.node_id.is_some();
    let total_weight = built.total_weight.max(1e-9);
    let root_avg_us = (built.root.weighted_dur_us / total_weight).max(1.0);

    let mut tree_text = String::new();
    let pop_note = if pop_est > built.candidate_count as u64 {
        format!(" | pop: {pop_est} est ({pop_count} sampled)")
    } else {
        String::new()
    };
    let _ = writeln!(
        tree_text,
        "Trace: {} ({}) | range: {} ({} of {} traces{pop_note}, P50 ~{}ms | P95 ~{}ms)",
        base_tx,
        segment.unwrap_or("all"),
        built.latency_range,
        built.selected_count,
        built.candidate_count,
        built.p50_sample_ms,
        built.p95_sample_ms
    );
    if let Some(pid) = root_node.parent_id
        && let Some(parent) = find_node_by_id(&built.root, pid)
    {
        let _ = writeln!(
            tree_text,
            "Expanding #{}: {} (Parent: #{} {})",
            root_node.node_id, root_node.label, parent.node_id, parent.label
        );
    }

    render_tree_lines(
        root_node,
        0,
        max_depth,
        reveal_hidden_direct_kids,
        total_weight,
        root_avg_us,
        high_alloc_warn,
        &mut tree_text,
    );

    let mut issues = Vec::new();
    collect_issues(&built.root, total_weight, high_alloc_warn, &mut issues);
    if !issues.is_empty() {
        let _ = writeln!(tree_text, "\nIssues:");
        for iss in &issues {
            if iss["kind"].as_str() == Some("high_allocations") {
                let _ = writeln!(
                    tree_text,
                    "  [#{} {}] {} — High allocations (~{} allocs/req)",
                    iss["node_id"],
                    iss["category"].as_str().unwrap_or("app"),
                    iss["label"].as_str().unwrap_or(""),
                    iss["avg_allocations"]
                );
            } else {
                let _ = writeln!(
                    tree_text,
                    "  [#{} {}] {} — N+1 ({}x avg, {}ms total) @ {}",
                    iss["node_id"],
                    iss["category"].as_str().unwrap_or("db"),
                    iss["label"].as_str().unwrap_or(""),
                    iss["avg_reps"],
                    iss["avg_duration_ms"],
                    iss["source_location"].as_str().unwrap_or("unknown")
                );
            }
        }
    }

    let mut nodes_json = Vec::new();
    collect_nodes_json(
        root_node,
        0,
        max_depth,
        reveal_hidden_direct_kids,
        total_weight,
        root_avg_us,
        &mut nodes_json,
    );

    let hidden_count = built.total_nodes.saturating_sub(nodes_json.len());
    if hidden_count > 0 {
        let _ = writeln!(
            tree_text,
            "\n{hidden_count} nodes hidden. Pass node_id=N (or get_trace_node_detail) to inspect."
        );
    }

    Ok(json!({
        "latency_range": built.latency_range,
        "pinned_until_ms": pinned_until_ms,
        "population_count": pop_count,
        "population_estimated_count": pop_est,
        "candidate_trace_count": built.candidate_count,
        "trace_count": built.selected_count,
        "weighted_trace_count": round2(built.total_weight),
        "sample_reasons": built.sample_reasons,
        "p50_sample_ms": built.p50_sample_ms,
        "p95_sample_ms": built.p95_sample_ms,
        "total_nodes": built.total_nodes,
        "hidden_nodes": hidden_count,
        "tree_text": tree_text.trim_end(),
        "nodes": nodes_json,
        "issues": issues,
    }))
}

#[allow(clippy::too_many_arguments)]
fn render_tree_lines(
    node: &AggNode,
    depth: usize,
    max_depth: usize,
    reveal_hidden_here: bool,
    total_weight: f64,
    root_avg_us: f64,
    high_alloc_warn: u64,
    out: &mut String,
) {
    let indent = "  ".repeat(depth);
    let avg_ms = round2((node.weighted_dur_us / total_weight) / 1000.0);
    let avg_self_ms = round2((node.weighted_self_us / total_weight) / 1000.0);
    let pct = round2(((node.weighted_dur_us / total_weight) / root_avg_us) * 100.0);
    let w_occ = node.weighted_occurrences.max(1e-9);
    let avg_reps = round2(node.weighted_reps / w_occ);
    let reps_tag = if avg_reps > 1.05 {
        format!(" ×{avg_reps}")
    } else {
        String::new()
    };
    let n1_tag = if node.n_plus_one_occurrences > 0 {
        " ◆ N+1"
    } else {
        ""
    };
    let avg_allocs = (node.weighted_allocations / total_weight).round() as u64;
    let child_alloc_warn = (high_alloc_warn / 4).max(1);
    let alloc_tag = if high_alloc_warn > 0
        && ((depth == 0 && avg_allocs >= high_alloc_warn)
            || (depth > 0 && avg_allocs >= child_alloc_warn))
    {
        format!(" [alloc! ~{avg_allocs}]")
    } else {
        String::new()
    };
    let expandable = if !node.children.is_empty() {
        " ▸"
    } else {
        ""
    };
    let _ = writeln!(
        out,
        "{indent}[#{} {}] {}{}{expandable} ··· {}ms ({}% | self: {}ms){n1_tag}{alloc_tag}",
        node.node_id, node.category, node.label, reps_tag, avg_ms, pct, avg_self_ms
    );

    if depth >= max_depth {
        return;
    }

    let visible_kids: Vec<&AggNode> = node
        .children
        .iter()
        .filter(|c| reveal_hidden_here || !c.hidden_by_default)
        .collect();
    let hide_fast_leaves = visible_kids.len() > 8;
    let mut skipped_fast = 0usize;

    for (idx, child) in visible_kids.iter().enumerate() {
        let child_avg_ms = (child.weighted_dur_us / total_weight) / 1000.0;
        let is_last_non_skipped_hint = idx + 1 == visible_kids.len();
        if hide_fast_leaves
            && child.children.is_empty()
            && child.n_plus_one_occurrences == 0
            && child_avg_ms < 5.0
            && !is_last_non_skipped_hint
        {
            skipped_fast += 1;
            continue;
        }
        render_tree_lines(
            child,
            depth + 1,
            max_depth,
            false,
            total_weight,
            root_avg_us,
            high_alloc_warn,
            out,
        );
    }
    if skipped_fast > 0 {
        let child_indent = "  ".repeat(depth + 1);
        let _ = writeln!(
            out,
            "{child_indent}({skipped_fast} of {} children are < 5ms; inspect with node_id={})",
            visible_kids.len(),
            node.node_id
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_nodes_json(
    node: &AggNode,
    depth: usize,
    max_depth: usize,
    reveal_hidden_here: bool,
    total_weight: f64,
    root_avg_us: f64,
    out: &mut Vec<Value>,
) {
    if out.len() >= 150 {
        return;
    }
    let w_occ = node.weighted_occurrences.max(1e-9);
    let avg_dur_ms = round2((node.weighted_dur_us / total_weight) / 1000.0);
    let avg_self_ms = round2((node.weighted_self_us / total_weight) / 1000.0);
    let pct = round2(((node.weighted_dur_us / total_weight) / root_avg_us) * 100.0);
    let occ_pct = round2(((node.weighted_occurrences / total_weight) * 100.0).min(100.0));
    let avg_reps = round2(node.weighted_reps / w_occ);
    let avg_allocations = (node.weighted_allocations / total_weight).round() as u64;

    out.push(json!({
        "node_id": node.node_id,
        "parent_id": node.parent_id,
        "depth": depth,
        "category": node.category,
        "op": node.op,
        "label": node.label,
        "description": node.description,
        "avg_duration_ms": avg_dur_ms,
        "avg_self_ms": avg_self_ms,
        "pct_of_trace": pct,
        "occurrence_pct": occ_pct,
        "avg_reps": avg_reps,
        "max_reps": node.max_reps,
        "avg_allocations": avg_allocations,
        "is_n_plus_one": node.n_plus_one_occurrences > 0,
        "has_children": !node.children.is_empty(),
        "source_location": node.source_location,
        "call_stack": node.call_stack,
    }));

    if depth >= max_depth {
        return;
    }
    for child in &node.children {
        if !reveal_hidden_here && child.hidden_by_default {
            continue;
        }
        collect_nodes_json(
            child,
            depth + 1,
            max_depth,
            false,
            total_weight,
            root_avg_us,
            out,
        );
    }
}

fn collect_issues(node: &AggNode, total_weight: f64, high_alloc_warn: u64, out: &mut Vec<Value>) {
    let avg_allocations = (node.weighted_allocations / total_weight).round() as u64;
    if node.n_plus_one_occurrences > 0 {
        let w_occ = node.weighted_occurrences.max(1e-9);
        out.push(json!({
            "node_id": node.node_id,
            "kind": "n_plus_one",
            "category": node.category,
            "label": node.label,
            "description": node.description,
            "avg_reps": round2(node.weighted_reps / w_occ),
            "max_reps": node.max_reps,
            "avg_duration_ms": round2((node.weighted_dur_us / total_weight) / 1000.0),
            "avg_allocations": avg_allocations,
            "source_location": node.source_location,
            "call_stack": node.call_stack,
        }));
    }
    let child_alloc_warn = (high_alloc_warn / 4).max(1);
    if high_alloc_warn > 0
        && ((node.node_id == 0 && avg_allocations >= high_alloc_warn)
            || (node.node_id > 0 && avg_allocations >= child_alloc_warn))
    {
        out.push(json!({
            "node_id": node.node_id,
            "kind": "high_allocations",
            "category": node.category,
            "label": node.label,
            "description": node.description,
            "avg_allocations": avg_allocations,
            "avg_duration_ms": round2((node.weighted_dur_us / total_weight) / 1000.0),
            "source_location": node.source_location,
        }));
    }
    for c in &node.children {
        collect_issues(c, total_weight, high_alloc_warn, out);
    }
}

fn format_span_label(_category: &str, op: &str, desc: &str, is_sql: bool) -> String {
    if is_sql && !desc.is_empty() {
        let upper = desc.to_ascii_uppercase();
        if let Some(table) = extract_sql_verb_table(&upper, desc) {
            return table;
        }
    }
    if desc.is_empty() {
        op.to_owned()
    } else {
        desc.chars().take(72).collect()
    }
}

fn extract_sql_verb_table(upper: &str, orig: &str) -> Option<String> {
    let verb = ["SELECT", "INSERT INTO", "UPDATE", "DELETE FROM"]
        .into_iter()
        .find(|v| upper.starts_with(v))?;
    let needle = match verb {
        "SELECT" => " FROM ",
        "INSERT INTO" => "INSERT INTO ",
        "UPDATE" => "UPDATE ",
        "DELETE FROM" => "DELETE FROM ",
        _ => return None,
    };
    let pos = upper.find(needle)?;
    let rest = orig[pos + needle.len()..].trim_start();
    let table_end = rest
        .find(|c: char| c.is_whitespace() || matches!(c, '(' | ',' | ';'))
        .unwrap_or(rest.len());
    let table = rest[..table_end].trim_matches(|c| matches!(c, '"' | '`'));
    if table.is_empty() {
        return None;
    }
    let short_verb = verb.split_whitespace().next().unwrap_or(verb);
    let prep = match short_verb {
        "SELECT" | "DELETE" => "FROM",
        "INSERT" => "INTO",
        _ => "",
    };
    if prep.is_empty() {
        Some(format!("{short_verb} {table}"))
    } else {
        Some(format!("{short_verb} {prep} {table}"))
    }
}

fn span_timestamp_us(val: &Value) -> Option<i64> {
    serde_json::from_value::<oxi_ingest::apm::EpochMicros>(val.clone())
        .ok()
        .map(|t| t.0)
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

pub fn validate_latency_range_param(raw: &str) -> Result<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "full" => Ok("full"),
        "fastest" => Ok("fastest"),
        "slowest" => Ok("slowest"),
        other => bail!("unsupported latency_range '{other}' (expected full, fastest, or slowest)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::apm::{ApmFlushBatch, ApmTraceRecord};

    fn make_trace_payload(
        event_id: &str,
        tx_name: &str,
        dur_ms: u64,
        db_ms: u64,
        n1_reps: usize,
    ) -> Vec<u8> {
        let base = 1_764_974_880.0_f64;
        let dur_s = dur_ms as f64 / 1000.0;
        let mut spans = vec![
            json!({
                "span_id": "mw1",
                "op": "http.middleware",
                "description": "Rack::Runtime",
                "start_timestamp": base,
                "timestamp": base + dur_s,
            }),
            json!({
                "span_id": "mw2",
                "parent_span_id": "mw1",
                "op": "http.middleware",
                "description": "Rack::Attack",
                "start_timestamp": base + 0.001,
                "timestamp": base + dur_s,
            }),
            json!({
                "span_id": "ctrl",
                "parent_span_id": "mw2",
                "op": "graphql.execute",
                "description": "graphql.execute",
                "start_timestamp": base + 0.002,
                "timestamp": base + dur_s,
            }),
        ];
        for i in 0..n1_reps {
            let s = base + 0.003 + (i as f64) * 0.002;
            spans.push(json!({
                "span_id": format!("sql-{i}"),
                "parent_span_id": "ctrl",
                "op": "db.sql.active_record",
                "description": format!("SELECT \"products\".* FROM \"products\" WHERE \"id\" = {}", i + 1),
                "start_timestamp": s,
                "timestamp": s + (db_ms as f64 / (n1_reps.max(1) as f64 * 1000.0)),
                "data": {
                    "call_stack": [
                        "app/services/catalog_pricing_service.rb:12 in line_item_payload",
                        "app/graphql/resolvers/catalog_resolver.rb:20 in resolve"
                    ]
                }
            }));
        }
        let body = json!({
            "event_id": event_id,
            "type": "transaction",
            "platform": "ruby",
            "transaction": tx_name,
            "start_timestamp": base,
            "timestamp": base + dur_s,
            "contexts": { "trace": { "trace_id": "11111111111111111111111111111111", "op": "http.server", "status": "ok" } },
            "spans": spans,
        });
        zstd::bulk::compress(body.to_string().as_bytes(), 1).unwrap()
    }

    #[test]
    fn aggregate_trace_slices_fastest_vs_slowest_collapses_middleware_and_drills_nodes() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let now = 1_764_974_880_000_i64;
        let mut traces = Vec::new();
        for i in 0..10 {
            let dur_ms = if i < 7 { 20 + i } else { 200 + i * 20 };
            let db_ms = if i < 7 { 10 } else { 150 };
            traces.push(ApmTraceRecord {
                event_id: format!("ev-{i:032x}"),
                project_id: 1,
                trace_id: Some("11111111111111111111111111111111".into()),
                transaction_name: "graphql:GetCatalog".into(),
                handler_name: None,
                route_name: None,
                segment: "json".into(),
                environment: "production".into(),
                release_name: None,
                platform: "ruby".into(),
                op: "http.server".into(),
                status: "ok".into(),
                timestamp_ms: now + i as i64,
                duration_us: dur_ms * 1000,
                db_us: db_ms * 1000,
                view_us: 0,
                cache_us: 0,
                http_us: 0,
                app_us: (dur_ms - db_ms) * 1000,
                span_count: 10,
                allocations: if i >= 7 { 14_000 } else { 500 },
                allocations_approximate: false,
                gc_us: 0,
                has_n_plus_one: true,
                sample_reason: "slow".into(),
                sample_weight: 1.0,
                payload_zstd: make_trace_payload(
                    &format!("ev-{i:032x}"),
                    "graphql:GetCatalog",
                    dur_ms,
                    db_ms,
                    6,
                ),
            });
        }
        store
            .flush_apm_batch(&ApmFlushBatch {
                traces,
                ..Default::default()
            })
            .unwrap();

        let q_fast = crate::apm::EndpointDetailQuery {
            project_id: 1,
            environment: None,
            transaction_name: "graphql:GetCatalog".into(),
            since_ms: now - 1000,
            until_ms: now + 5000,
        };
        let fast = store
            .compute_aggregate_trace(
                &q_fast,
                "graphql:GetCatalog",
                Some("json"),
                &AggregateTraceOptions {
                    latency_range: "fastest".into(),
                    node_id: None,
                    depth: 4,
                },
            )
            .unwrap();
        let slow = store
            .compute_aggregate_trace(
                &q_fast,
                "graphql:GetCatalog",
                Some("json"),
                &AggregateTraceOptions {
                    latency_range: "slowest".into(),
                    node_id: None,
                    depth: 4,
                },
            )
            .unwrap();

        assert_eq!(fast["trace_count"], 3);
        assert_eq!(slow["trace_count"], 3);
        let fast_text = fast["tree_text"].as_str().unwrap();
        let slow_text = slow["tree_text"].as_str().unwrap();
        assert!(fast_text.contains("2 middleware layers"));
        assert!(slow_text.contains("SELECT FROM products"));
        assert!(slow["nodes"][0]["avg_duration_ms"].as_f64().unwrap() > 150.0);
        assert!(fast["nodes"][0]["avg_duration_ms"].as_f64().unwrap() < 40.0);

        // Expand middleware collapsed node (#1) to reveal hidden layers!
        let mw_expanded = store
            .compute_aggregate_trace(
                &q_fast,
                "graphql:GetCatalog",
                Some("json"),
                &AggregateTraceOptions {
                    latency_range: "slowest".into(),
                    node_id: Some(1),
                    depth: 2,
                },
            )
            .unwrap();
        assert!(
            mw_expanded["tree_text"]
                .as_str()
                .unwrap()
                .contains("Rack::Runtime")
        );

        let slow_issues = slow["issues"].as_array().unwrap();
        assert!(slow_text.contains("[alloc! ~14000]"));
        assert!(
            slow_issues
                .iter()
                .any(|iss| iss["kind"] == "high_allocations" && iss["node_id"] == 0)
        );
        let sql_node_id = slow_issues
            .iter()
            .find(|iss| iss["kind"] == "n_plus_one")
            .unwrap()["node_id"]
            .as_u64()
            .unwrap() as usize;
        let detail = store
            .apm_endpoint_trace_node(&TraceNodeDetailQuery {
                project_id: 1,
                environment: None,
                transaction_name: "graphql:GetCatalog<sk-segment>json</sk-segment>".into(),
                segment: None,
                latency_range: "slowest".into(),
                node_id: sql_node_id,
                since_ms: now - 1000,
                until_ms: now + 5000,
            })
            .unwrap()
            .expect("node detail present");
        assert_eq!(detail["is_n_plus_one"], true);
        assert_eq!(
            detail["call_stack"][0],
            "app/services/catalog_pricing_service.rb:12 in line_item_payload"
        );
        assert!(validate_latency_range_param("fastest").is_ok());
        assert!(validate_latency_range_param("bogus").is_err());
    }
}
