//! Agent-friendly output rendering (`json`, `jsonl`, and token-compact `md`)
//! plus bounded byte truncation that always preserves valid JSON.

use clap::ValueEnum;
use serde_json::{Value, json};
use std::fmt::Write as _;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Json,
    Jsonl,
    Md,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RenderView {
    Generic,
    Pretty,
    Diagnose,
    Logs,
    LogPatterns,
    LogStats,
    Issues,
    IssueContext,
    Endpoints,
    EndpointDetail,
    TraceNode,
    NPlusOne,
    Trace,
    Releases,
    Deploys,
    Trends,
    Monitors,
    Queue,
    Auth,
}

pub fn render_output(
    value: &Value,
    view: RenderView,
    format: OutputFormat,
    max_bytes: Option<usize>,
    full: bool,
) -> anyhow::Result<String> {
    let limit = if full { None } else { max_bytes };
    match format {
        OutputFormat::Json => {
            let text = if matches!(view, RenderView::Pretty) {
                serde_json::to_string_pretty(value)?
            } else {
                serde_json::to_string(value)?
            };
            if let Some(max) = limit
                && text.len() > max
            {
                let truncated = truncate_json_value(value, max)?;
                return Ok(truncated);
            }
            Ok(text)
        }
        OutputFormat::Jsonl => {
            let mut lines = Vec::new();
            if let Some(arr) = value
                .get("items")
                .or_else(|| value.get("findings"))
                .and_then(Value::as_array)
            {
                for item in arr {
                    lines.push(serde_json::to_string(item)?);
                }
            } else {
                lines.push(serde_json::to_string(value)?);
            }
            let joined = lines.join("\n");
            if let Some(max) = limit
                && joined.len() > max
            {
                let mut kept = String::new();
                for line in lines {
                    if !kept.is_empty() && kept.len() + 1 + line.len() > max {
                        break;
                    }
                    if line.len() > max && kept.is_empty() {
                        break;
                    }
                    if !kept.is_empty() {
                        kept.push('\n');
                    }
                    kept.push_str(&line);
                }
                return Ok(kept);
            }
            Ok(joined)
        }
        OutputFormat::Md => {
            let md = render_markdown(value, view);
            if let Some(max) = limit
                && md.len() > max
            {
                let mut end = max.min(md.len());
                while end > 0 && !md.is_char_boundary(end) {
                    end -= 1;
                }
                return Ok(format!(
                    "{}\n\n... (truncated at {end} bytes; re-run with --full)",
                    &md[..end]
                ));
            }
            Ok(md)
        }
    }
}

fn truncate_json_value(value: &Value, max_bytes: usize) -> anyhow::Result<String> {
    // First attempt preserving schema shape by slicing array fields (`items` / `findings`).
    for key in ["items", "findings", "correlated_logs"] {
        if let Some(arr) = value.get(key).and_then(Value::as_array) {
            let mut lo = 0usize;
            let mut hi = arr.len();
            let mut best = None;
            while lo <= hi {
                let mid = (lo + hi) / 2;
                let mut cloned = value.clone();
                if let Some(obj) = cloned.as_object_mut() {
                    obj.insert(key.to_owned(), Value::Array(arr[..mid].to_vec()));
                    obj.insert("truncated".to_owned(), Value::Bool(true));
                    obj.insert("hint".to_owned(), json!("re-run with --full"));
                }
                let s = serde_json::to_string(&cloned)?;
                if s.len() <= max_bytes {
                    best = Some(s);
                    lo = mid + 1;
                } else if mid == 0 {
                    break;
                } else {
                    hi = mid - 1;
                }
            }
            if let Some(s) = best {
                return Ok(s);
            }
        }
    }
    let raw = serde_json::to_string(value)?;
    let budget = max_bytes.saturating_sub(140).max(64);
    let mut end = budget.min(raw.len());
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    Ok(serde_json::to_string(&json!({
        "truncated": true,
        "original_bytes": raw.len(),
        "preview": &raw[..end],
        "hint": "re-run with --full"
    }))?)
}

fn render_markdown(value: &Value, view: RenderView) -> String {
    let mut out = String::new();
    match view {
        RenderView::Diagnose => {
            let status = value["health_status"].as_str().unwrap_or("unknown");
            let summary = value["summary"].as_str().unwrap_or("");
            let _ = writeln!(out, "## Oxiscope Diagnose: `{status}`");
            let _ = writeln!(out, "{summary}\n");
            if let Some(findings) = value["findings"].as_array() {
                if findings.is_empty() {
                    let _ = writeln!(out, "No active anomalies detected in the selected window.");
                } else {
                    let _ = writeln!(out, "### Findings");
                    for f in findings {
                        let sev = f["severity"].as_str().unwrap_or("info");
                        let sig = f["signal"].as_str().unwrap_or("");
                        let title = f["title"].as_str().unwrap_or("");
                        let cmd = f["command"].as_str().unwrap_or("");
                        let detail = f["detail"].as_str().unwrap_or("");
                        let _ = write!(out, "- **[{sev}/{sig}]** {title}");
                        if !detail.is_empty() {
                            let _ = write!(out, " — {detail}");
                        }
                        if !cmd.is_empty() {
                            let _ = write!(out, " (`{cmd}`)");
                        }
                        out.push('\n');
                    }
                }
            }
            if let Some(cmds) = value["recommended_commands"].as_array()
                && !cmds.is_empty()
            {
                let _ = writeln!(out, "\n### Next Commands");
                for c in cmds {
                    if let Some(s) = c.as_str() {
                        let _ = writeln!(out, "- `{s}`");
                    }
                }
            }
        }
        RenderView::Logs => {
            let items = value["items"].as_array();
            let _ = writeln!(out, "## Logs ({} items)", items.map_or(0, Vec::len));
            if let Some(arr) = items {
                for l in arr {
                    let lvl = l["level"].as_str().unwrap_or("info");
                    let svc = l["service"].as_str().unwrap_or("app");
                    let ts = l["timestamp_ms"].as_i64().unwrap_or(0);
                    let body = l["body"].as_str().unwrap_or("");
                    let tid = l["trace_id"]
                        .as_str()
                        .map(|t| format!(" trace={}", &t[..t.len().min(12)]))
                        .unwrap_or_default();
                    let _ = writeln!(out, "- `{ts}` [{lvl}/{svc}{tid}] {body}");
                }
            }
        }
        RenderView::LogPatterns => {
            let _ = writeln!(out, "## Log Patterns");
            let _ = writeln!(
                out,
                "| Level | Service | Count | Delta | New | Template | Trace |"
            );
            let _ = writeln!(out, "|---|---|---:|---:|:---:|---|---|");
            if let Some(arr) = value["items"].as_array() {
                for p in arr {
                    let delta = p["delta_pct"]
                        .as_f64()
                        .map(|d| format!("{d:+.1}%"))
                        .unwrap_or_else(|| "-".into());
                    let is_new = if p["is_new"].as_bool().unwrap_or(false) {
                        "yes"
                    } else {
                        "no"
                    };
                    let tid = p["sample_trace_id"]
                        .as_str()
                        .map(|s| &s[..s.len().min(12)])
                        .unwrap_or("-");
                    let _ = writeln!(
                        out,
                        "| {} | {} | {} | {} | {} | `{}` | `{}` |",
                        p["level"].as_str().unwrap_or(""),
                        p["service"].as_str().unwrap_or(""),
                        p["count"].as_u64().unwrap_or(0),
                        delta,
                        is_new,
                        p["pattern_template"].as_str().unwrap_or(""),
                        tid
                    );
                }
            }
        }
        RenderView::LogStats => {
            let _ = writeln!(
                out,
                "## Log Stats\ntotal={} error={} warn={} error_rate={:.2}%",
                value["total_logs"].as_u64().unwrap_or(0),
                value["error_logs"].as_u64().unwrap_or(0),
                value["warn_logs"].as_u64().unwrap_or(0),
                value["error_rate"].as_f64().unwrap_or(0.0) * 100.0
            );
        }
        RenderView::IssueContext => {
            let issue = &value["issue"];
            let title = sanitize_inline(
                issue["title"].as_str().unwrap_or(""),
                ISSUE_CONTEXT_MAX_INLINE_CHARS,
            );
            let culprit = issue["culprit"]
                .as_str()
                .map(|s| sanitize_inline(s, ISSUE_CONTEXT_MAX_INLINE_CHARS))
                .unwrap_or_else(|| "-".to_owned());
            let _ = writeln!(
                out,
                "## Issue `{}` — {}",
                issue["id"].as_str().unwrap_or(""),
                title
            );
            let _ = writeln!(
                out,
                "category={} status={} count={} culprit={}",
                issue["category"].as_str().unwrap_or(""),
                issue["status"].as_str().unwrap_or(""),
                issue["count"].as_i64().unwrap_or(0),
                culprit
            );
            let event = &value["event"];
            write_issue_metadata(&mut out, value, issue, event);
            write_issue_event_details(&mut out, event);
            write_issue_problem(&mut out, issue, event);
            if let Some(frames) = value["in_app_frames"].as_array()
                && !frames.is_empty()
            {
                let _ = writeln!(out, "\n### Top In-App Frames");
                for f in frames {
                    let _ = writeln!(
                        out,
                        "- `{}`:`{}` in `{}`",
                        f["filename"].as_str().unwrap_or("?"),
                        f["lineno"].as_i64().unwrap_or(0),
                        f["function"].as_str().unwrap_or("?")
                    );
                }
            }
            write_linked_trace(&mut out, &value["linked_trace"]);
            if let Some(logs) = value["correlated_logs"].as_array()
                && !logs.is_empty()
            {
                let _ = writeln!(out, "\n### Correlated Logs ({})", logs.len());
                for l in logs.iter().take(10) {
                    let _ = writeln!(
                        out,
                        "- [{}] {}",
                        l["level"].as_str().unwrap_or(""),
                        l["body"].as_str().unwrap_or("")
                    );
                }
            }
            write_next_commands(&mut out, &value["next_commands"]);
        }
        RenderView::Endpoints => {
            let _ = writeln!(out, "## APM Endpoints");
            let _ = writeln!(
                out,
                "| Endpoint | Platform | RPM | p95 | Apdex | Misery | Impact |"
            );
            let _ = writeln!(out, "|---|---|---:|---:|---:|---:|---:|");
            if let Some(arr) = value["items"].as_array() {
                for e in arr {
                    let _ = writeln!(
                        out,
                        "| `{}` | {} | {:.1} | {:.1}ms | {:.2} | {:.1}% | {:.2} |",
                        e["transaction"].as_str().unwrap_or(""),
                        e["platform"].as_str().unwrap_or("unknown"),
                        e["rpm"].as_f64().unwrap_or(0.0),
                        e["p95_ms"].as_f64().unwrap_or(0.0),
                        e["apdex"].as_f64().unwrap_or(1.0),
                        e["user_misery"].as_f64().unwrap_or(0.0) * 100.0,
                        e["impact_score"].as_f64().unwrap_or(0.0),
                    );
                }
            }
        }
        RenderView::EndpointDetail => {
            let cnt = value["count"].as_u64().unwrap_or(0);
            let est = value["estimated_count"].as_u64().unwrap_or(cnt);
            let est_note = if est > cnt {
                format!(" est={est}")
            } else {
                String::new()
            };
            let _ = writeln!(
                out,
                "## Endpoint `{}` (count={cnt}{est_note} p50={}ms p95={}ms)",
                value["transaction"].as_str().unwrap_or(""),
                value["p50_ms"].as_f64().unwrap_or(0.0),
                value["p95_ms"].as_f64().unwrap_or(0.0),
            );
            if let Some(segs) = value["segments"].as_array()
                && !segs.is_empty()
            {
                let summary: Vec<String> = segs
                    .iter()
                    .map(|s| {
                        format!(
                            "{} ({}, p95={}ms)",
                            s["segment"].as_str().unwrap_or("ok"),
                            s["count"].as_u64().unwrap_or(0),
                            s["p95_ms"].as_f64().unwrap_or(0.0)
                        )
                    })
                    .collect();
                let _ = writeln!(out, "segments: {}", summary.join(", "));
            }
            if let Some(tree) = value["aggregate_trace"]["tree_text"].as_str() {
                let _ = writeln!(out, "\n### Aggregate Trace\n```\n{tree}\n```");
            }
        }
        RenderView::TraceNode => {
            if let Some(txt) = value["summary_text"].as_str() {
                let _ = writeln!(out, "```\n{txt}\n```");
            }
        }
        RenderView::Issues => {
            let _ = writeln!(out, "## Issues");
            if let Some(arr) = value["items"].as_array() {
                for i in arr {
                    let _ = writeln!(
                        out,
                        "- `[{}]` **{}** (x{}, status={}, id=`{}`)",
                        i["category"].as_str().unwrap_or("error"),
                        i["title"].as_str().unwrap_or(""),
                        i["count"].as_i64().unwrap_or(0),
                        i["status"].as_str().unwrap_or(""),
                        i["id"].as_str().unwrap_or("")
                    );
                }
            }
        }
        RenderView::Trace => {
            let _ = writeln!(
                out,
                "## Trace `{}` — {}",
                value["trace_id"].as_str().unwrap_or(""),
                value["transaction"].as_str().unwrap_or("")
            );
            let _ = writeln!(
                out,
                "duration={:.2}ms spans={} n+1={} errors={} logs={}",
                value["duration_ms"].as_f64().unwrap_or(0.0),
                value["span_count"].as_u64().unwrap_or(0),
                value["has_n_plus_one"].as_bool().unwrap_or(false),
                value["linked_errors"].as_array().map_or(0, Vec::len),
                value["correlated_logs"].as_array().map_or(0, Vec::len),
            );
            if let Some(seq) = value["event_sequence"].as_array()
                && !seq.is_empty()
            {
                let _ = writeln!(out, "\n### Event Sequence ({})", seq.len());
                for node in seq.iter().take(20) {
                    let depth = node["depth"].as_u64().unwrap_or(0) as usize;
                    let pad = "  ".repeat(depth.min(4));
                    let cnt = node["count"].as_u64().unwrap_or(1);
                    let cnt_str = if cnt > 1 {
                        format!("{cnt}x ")
                    } else {
                        String::new()
                    };
                    let n1 = if node["is_n_plus_one"].as_bool().unwrap_or(false) {
                        " [N+1]"
                    } else {
                        ""
                    };
                    let _ = writeln!(
                        out,
                        "{pad}- {cnt_str}**{}** `{}` ({:.2}ms){n1}",
                        node["op"].as_str().unwrap_or("span"),
                        node["description"].as_str().unwrap_or(""),
                        node["duration_ms"].as_f64().unwrap_or(0.0)
                    );
                }
            }
            if let Some(fns) = value["profile"]["top_functions"].as_array()
                && !fns.is_empty()
            {
                let _ = writeln!(out, "\n### Top Profiled Functions");
                for f in fns.iter().take(10) {
                    let _ = writeln!(
                        out,
                        "- `{}` self={:.1}% ({:.2}ms) total={:.1}%{}",
                        f["function"].as_str().unwrap_or(""),
                        f["self_pct"].as_f64().unwrap_or(0.0),
                        f["self_ms"].as_f64().unwrap_or(0.0),
                        f["total_pct"].as_f64().unwrap_or(0.0),
                        f["filename"]
                            .as_str()
                            .map(|s| format!(" ({s})"))
                            .unwrap_or_default()
                    );
                }
            }
        }
        RenderView::Deploys => {
            let _ = writeln!(out, "## Deploys");
            let _ = writeln!(
                out,
                "| Release | Env | Source | SHA | Requests | Crash-Free |",
            );
            let _ = writeln!(out, "|---|---|---|---|---:|---:|");
            if let Some(arr) = value["items"].as_array() {
                for d in arr {
                    let sha = d["git_sha"]
                        .as_str()
                        .map(|s| &s[..s.len().min(8)])
                        .unwrap_or("-");
                    let cfr = d["crash_free_rate"]
                        .as_f64()
                        .map(|v| format!("{:.2}%", v * 100.0))
                        .unwrap_or_else(|| "-".into());
                    let _ = writeln!(
                        out,
                        "| `{}` | {} | {} | `{}` | {} | {} |",
                        d["release"].as_str().unwrap_or(""),
                        d["environment"].as_str().unwrap_or(""),
                        d["source"].as_str().unwrap_or("auto"),
                        sha,
                        d["tx_count"].as_u64().unwrap_or(0),
                        cfr,
                    );
                }
            }
        }
        RenderView::Trends => {
            let scope = value["transaction"].as_str().unwrap_or("Project-Wide");
            let _ = writeln!(
                out,
                "## Latency Trends — `{scope}` (bucket={}m)",
                value["bucket_minutes"].as_i64().unwrap_or(1)
            );
            let cmp = &value["comparison"];
            if cmp["mode"].as_str() != Some("insufficient_baseline") {
                let _ = writeln!(
                    out,
                    "- Comparison (`{}`): p95 {:.1}ms -> {:.1}ms ({:+.1}%), RPM {:.1} -> {:.1} ({:+.1}%), allocs {} -> {}",
                    cmp["mode"].as_str().unwrap_or(""),
                    cmp["baseline"]["p95_ms"].as_f64().unwrap_or(0.0),
                    cmp["current"]["p95_ms"].as_f64().unwrap_or(0.0),
                    cmp["p95_change_pct"].as_f64().unwrap_or(0.0),
                    cmp["baseline"]["rpm"].as_f64().unwrap_or(0.0),
                    cmp["current"]["rpm"].as_f64().unwrap_or(0.0),
                    cmp["rpm_change_pct"].as_f64().unwrap_or(0.0),
                    cmp["baseline"]["avg_allocations"].as_u64().unwrap_or(0),
                    cmp["current"]["avg_allocations"].as_u64().unwrap_or(0),
                );
            }
            if let Some(anoms) = value["anomalies"].as_array()
                && !anoms.is_empty()
            {
                let _ = writeln!(out, "\n### Anomalies ({})", anoms.len());
                for a in anoms {
                    let _ = writeln!(
                        out,
                        "- `[{}]` **{}** (`{}`): {}",
                        a["severity"].as_str().unwrap_or("warning"),
                        a["kind"].as_str().unwrap_or(""),
                        a["scope"].as_str().unwrap_or("project"),
                        a["detail"].as_str().unwrap_or(""),
                    );
                }
            }
        }
        RenderView::Queue if value.get("pending_events").is_some() => {
            let _ = writeln!(out, "## Ingestion Queue & Forwarder");
            let _ = writeln!(
                out,
                "- Pending errors: {} ({} bytes), indexed: {}",
                value["pending_events"].as_u64().unwrap_or(0),
                value["pending_bytes"].as_u64().unwrap_or(0),
                value["indexed_events"].as_u64().unwrap_or(0)
            );
            if let Some(fwd) = value.get("error_forwarder")
                && fwd["enabled"].as_bool().unwrap_or(false)
            {
                let _ = writeln!(
                    out,
                    "- Error forwarder: forwarded={} retried={} failed={} dropped={} pending={} rate_limited={}",
                    fwd["forwarded"].as_u64().unwrap_or(0),
                    fwd["retried"].as_u64().unwrap_or(0),
                    fwd["failed"].as_u64().unwrap_or(0),
                    fwd["dropped"].as_u64().unwrap_or(0),
                    fwd["pending"].as_u64().unwrap_or(0),
                    fwd["rate_limited"].as_bool().unwrap_or(false),
                );
            }
        }
        _ => {
            let _ = writeln!(
                out,
                "```json\n{}\n```",
                serde_json::to_string_pretty(value).unwrap_or_default()
            );
        }
    }
    out.trim_end().to_owned()
}

const ISSUE_CONTEXT_MAX_TAGS: usize = 20;
const ISSUE_CONTEXT_MAX_INLINE_CHARS: usize = 256;
const ISSUE_CONTEXT_MAX_DETAIL_CHARS: usize = 512;
const ISSUE_CONTEXT_MAX_MESSAGE_CHARS: usize = 1024;

/// Flattens control whitespace and backticks so untrusted scalars stay single-line
/// without breaking Markdown headings or inline code spans.
fn sanitize_inline(s: &str, max_chars: usize) -> String {
    if !s.contains(['\r', '\n', '\t', '`']) && s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let trimmed = s.trim_matches(['\r', '\n', '\t']);
    let mut out = String::with_capacity(trimmed.len().min(max_chars));
    let mut count = 0usize;
    let mut truncated = false;
    let mut in_ctrl_ws = false;
    for ch in trimmed.chars() {
        let mapped = if matches!(ch, '\r' | '\n' | '\t') {
            if in_ctrl_ws {
                continue;
            }
            in_ctrl_ws = true;
            ' '
        } else {
            in_ctrl_ws = false;
            if ch == '`' { '\'' } else { ch }
        };
        if count == max_chars {
            truncated = true;
            break;
        }
        out.push(mapped);
        count += 1;
    }
    if truncated {
        out.push('…');
    }
    out
}

/// Truncates potentially multi-line text at `max_chars` Unicode scalars.
fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let prefix: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{prefix}…")
    } else {
        prefix
    }
}

/// Renders a JSON scalar as plain text; containers and null become `None`.
fn scalar_text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Renders a scalar sanitized onto one line, treating empty strings as absent.
fn inline_text(v: &Value, max_chars: usize) -> Option<String> {
    scalar_text(v)
        .map(|s| sanitize_inline(&s, max_chars))
        .filter(|s| !s.is_empty())
}

fn write_issue_metadata(out: &mut String, value: &Value, issue: &Value, event: &Value) {
    let pick = |key: &str| {
        inline_text(&issue[key], ISSUE_CONTEXT_MAX_INLINE_CHARS)
            .or_else(|| inline_text(&event[key], ISSUE_CONTEXT_MAX_INLINE_CHARS))
    };
    let fields = [
        (
            "project",
            inline_text(&issue["project_id"], ISSUE_CONTEXT_MAX_INLINE_CHARS),
            false,
        ),
        ("level", pick("level"), false),
        ("platform", pick("platform"), false),
        (
            "env",
            inline_text(&event["environment"], ISSUE_CONTEXT_MAX_INLINE_CHARS),
            false,
        ),
        (
            "release",
            inline_text(&event["release"], ISSUE_CONTEXT_MAX_INLINE_CHARS),
            false,
        ),
        (
            "server",
            inline_text(&event["server_name"], ISSUE_CONTEXT_MAX_INLINE_CHARS),
            false,
        ),
        (
            "event",
            inline_text(&issue["latest_event_id"], ISSUE_CONTEXT_MAX_INLINE_CHARS)
                .or_else(|| inline_text(&event["event_id"], ISSUE_CONTEXT_MAX_INLINE_CHARS)),
            true,
        ),
        (
            "trace",
            inline_text(&value["trace_id"], ISSUE_CONTEXT_MAX_INLINE_CHARS),
            true,
        ),
    ];
    let parts: Vec<String> = fields
        .into_iter()
        .filter_map(|(key, val, code)| {
            val.map(|v| {
                if code {
                    format!("{key}=`{v}`")
                } else {
                    format!("{key}={v}")
                }
            })
        })
        .collect();
    if !parts.is_empty() {
        let _ = writeln!(out, "{}", parts.join(" "));
    }
}

fn write_issue_event_details(out: &mut String, event: &Value) {
    let mut tags = event_tags(&event["tags"]);
    if !tags.is_empty() {
        tags.sort();
        let extra = tags.len().saturating_sub(ISSUE_CONTEXT_MAX_TAGS);
        let shown: Vec<String> = tags
            .iter()
            .take(ISSUE_CONTEXT_MAX_TAGS)
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        let suffix = if extra > 0 {
            format!(" (+{extra} more)")
        } else {
            String::new()
        };
        let _ = writeln!(out, "tags: {}{suffix}", shown.join(", "));
    }
    if let Some(url) = inline_text(&event["request"]["url"], ISSUE_CONTEXT_MAX_DETAIL_CHARS) {
        match inline_text(&event["request"]["method"], ISSUE_CONTEXT_MAX_INLINE_CHARS) {
            Some(method) => {
                let _ = writeln!(out, "request: {method} {url}");
            }
            None => {
                let _ = writeln!(out, "request: {url}");
            }
        }
    }
    if let Some(contexts) = event["contexts"].as_object() {
        let mut names: Vec<&String> = contexts.keys().filter(|k| *k != "trace").collect();
        names.sort();
        let parts: Vec<String> = names
            .into_iter()
            .filter_map(|name| summarize_context(name, &contexts[name]))
            .collect();
        if !parts.is_empty() {
            let _ = writeln!(out, "contexts: {}", parts.join(", "));
        }
    }
}

/// Collects `(key, value)` tag pairs from either a JSON object or Sentry's
/// `[[key, value], ...]` array form, skipping malformed entries.
fn event_tags(tags: &Value) -> Vec<(String, String)> {
    let pair = |k: &str, v: &Value| {
        let key = sanitize_inline(k, ISSUE_CONTEXT_MAX_INLINE_CHARS);
        if key.is_empty() {
            return None;
        }
        let val = scalar_text(v)
            .map(|s| sanitize_inline(&s, ISSUE_CONTEXT_MAX_INLINE_CHARS))
            .unwrap_or_default();
        Some((key, val))
    };
    match tags {
        Value::Object(map) => map.iter().filter_map(|(k, v)| pair(k, v)).collect(),
        Value::Array(items) => items
            .iter()
            .filter_map(|entry| match entry.as_array().map(Vec::as_slice) {
                Some([Value::String(k), v]) => pair(k, v),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Summarizes one Sentry context as `name=<name> <version>` when it carries a
/// `name`, otherwise as `name(k=v ...)` over its scalar fields. Nested objects
/// are never dumped; a context with no scalar fields is omitted.
fn summarize_context(name: &str, ctx: &Value) -> Option<String> {
    let obj = ctx.as_object()?;
    let ctx_name = sanitize_inline(name, ISSUE_CONTEXT_MAX_INLINE_CHARS);
    if ctx_name.is_empty() {
        return None;
    }
    if let Some(label) = inline_text(&ctx["name"], ISSUE_CONTEXT_MAX_INLINE_CHARS) {
        return Some(
            match inline_text(&ctx["version"], ISSUE_CONTEXT_MAX_INLINE_CHARS) {
                Some(version) => format!("{ctx_name}={label} {version}"),
                None => format!("{ctx_name}={label}"),
            },
        );
    }
    let mut fields: Vec<(String, String)> = obj
        .iter()
        .filter(|(k, _)| *k != "type")
        .filter_map(|(k, v)| {
            let fk = sanitize_inline(k, ISSUE_CONTEXT_MAX_INLINE_CHARS);
            if fk.is_empty() {
                return None;
            }
            inline_text(v, ISSUE_CONTEXT_MAX_INLINE_CHARS).map(|t| (fk, t))
        })
        .collect();
    if fields.is_empty() {
        return None;
    }
    fields.sort();
    let joined: Vec<String> = fields.iter().map(|(k, v)| format!("{k}={v}")).collect();
    Some(format!("{ctx_name}({})", joined.join(" ")))
}

/// Emits `### Exception` from `event.exception.values`, falling back to a
/// `### Message` section when the event message adds information beyond the
/// issue title.
fn write_issue_problem(out: &mut String, issue: &Value, event: &Value) {
    let exceptions: Vec<String> = event
        .pointer("/exception/values")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(|exc| {
                    match (
                        inline_text(&exc["type"], ISSUE_CONTEXT_MAX_INLINE_CHARS),
                        inline_text(&exc["value"], ISSUE_CONTEXT_MAX_DETAIL_CHARS),
                    ) {
                        (Some(t), Some(v)) => Some(format!("- **{t}**: {v}")),
                        (Some(t), None) => Some(format!("- **{t}**")),
                        (None, Some(v)) => Some(format!("- {v}")),
                        (None, None) => None,
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    if !exceptions.is_empty() {
        let _ = writeln!(out, "\n### Exception\n{}", exceptions.join("\n"));
        return;
    }
    let message = [
        &event["message"],
        &event["message"]["formatted"],
        &event["logentry"]["formatted"],
        &event["logentry"]["message"],
    ]
    .into_iter()
    .find_map(|v| v.as_str().filter(|s| !s.trim().is_empty()));
    if let Some(msg) = message
        && msg.trim() != issue["title"].as_str().unwrap_or("").trim()
    {
        let truncated = truncate_chars(msg, ISSUE_CONTEXT_MAX_MESSAGE_CHARS);
        let _ = writeln!(out, "\n### Message\n{truncated}");
    }
}

fn write_linked_trace(out: &mut String, trace: &Value) {
    if !trace.is_object() {
        return;
    }
    let _ = writeln!(
        out,
        "\n### Linked Trace\n- `{}` **{}** ({:.2}ms, spans={}, n+1={})",
        trace["trace_id"].as_str().unwrap_or(""),
        trace["transaction"].as_str().unwrap_or(""),
        trace["duration_ms"].as_f64().unwrap_or(0.0),
        trace["span_count"].as_u64().unwrap_or(0),
        trace["has_n_plus_one"].as_bool().unwrap_or(false)
    );
}

fn write_next_commands(out: &mut String, cmds: &Value) {
    let cmds: Vec<&str> = cmds
        .as_array()
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    if cmds.is_empty() {
        return;
    }
    let _ = writeln!(out, "\n### Next Commands");
    for c in cmds {
        let _ = writeln!(out, "- `{c}`");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_json_jsonl_and_truncates_safely() {
        let items: Vec<Value> = (0..12)
            .map(|i| json!({"id": i, "message": format!("錯誤訊息-{i}")}))
            .collect();
        let payload = json!({ "items": items });

        let pretty = render_output(
            &payload,
            RenderView::Pretty,
            OutputFormat::Json,
            None,
            false,
        )
        .unwrap();
        assert!(pretty.contains('\n'));

        let full = render_output(
            &payload,
            RenderView::Generic,
            OutputFormat::Json,
            Some(60),
            true,
        )
        .unwrap();
        let parsed_full: Value = serde_json::from_str(&full).unwrap();
        assert_eq!(parsed_full["items"].as_array().unwrap().len(), 12);

        let sliced = render_output(
            &payload,
            RenderView::Generic,
            OutputFormat::Json,
            Some(220),
            false,
        )
        .unwrap();
        assert!(sliced.len() <= 220);
        let parsed_sliced: Value = serde_json::from_str(&sliced).unwrap();
        assert_eq!(parsed_sliced["truncated"], true);
        assert!(parsed_sliced["items"].as_array().unwrap().len() < 12);

        let preview = render_output(
            &json!({ "blob": "錯誤訊息".repeat(60) }),
            RenderView::Generic,
            OutputFormat::Json,
            Some(120),
            false,
        )
        .unwrap();
        let parsed_preview: Value = serde_json::from_str(&preview).unwrap();
        assert_eq!(parsed_preview["truncated"], true);
        assert!(parsed_preview["preview"].is_string());

        let jsonl = render_output(
            &payload,
            RenderView::Generic,
            OutputFormat::Jsonl,
            Some(140),
            false,
        )
        .unwrap();
        assert!(jsonl.len() <= 140);
        assert!(!jsonl.is_empty());

        let single_too_large = render_output(
            &json!({"single": "x".repeat(200)}),
            RenderView::Generic,
            OutputFormat::Jsonl,
            Some(50),
            false,
        )
        .unwrap();
        assert!(single_too_large.is_empty());
    }

    #[test]
    fn renders_all_markdown_views_and_utf8_truncation() {
        let empty_diag = render_output(
            &json!({"health_status": "healthy", "summary": "ok", "findings": []}),
            RenderView::Diagnose,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(empty_diag.contains("No active anomalies detected"));

        let diag = render_output(
            &json!({
                "health_status": "degraded",
                "summary": "High N+1 rate",
                "findings": [{
                    "severity": "critical",
                    "signal": "apm",
                    "title": "N+1 SQL",
                    "detail": "12x queries",
                    "command": "oxi endpoints"
                }],
                "recommended_commands": ["oxi diagnose"]
            }),
            RenderView::Diagnose,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(diag.contains("[critical/apm]"));
        assert!(diag.contains("### Next Commands"));

        let logs = render_output(
            &json!({"items": [
                {"level": "error", "service": "web", "timestamp_ms": 100, "body": "boom", "trace_id": "abcdef1234567890"},
                {"level": "info", "service": "worker", "timestamp_ms": 101, "body": "ok"}
            ]}),
            RenderView::Logs,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(logs.contains("trace=abcdef123456"));

        let patterns = render_output(
            &json!({"items": [
                {"level": "error", "service": "web", "count": 5, "delta_pct": 12.5, "is_new": true, "pattern_template": "err <ID>", "sample_trace_id": "1234567890abcdef"},
                {"level": "info", "service": "web", "count": 2, "is_new": false, "pattern_template": "ok"}
            ]}),
            RenderView::LogPatterns,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(patterns.contains("+12.5%"));

        let stats = render_output(
            &json!({"total_logs": 100, "error_logs": 5, "warn_logs": 10, "error_rate": 0.05}),
            RenderView::LogStats,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(stats.contains("error_rate=5.00%"));

        let ctx = render_output(
            &json!({
                "issue": {"id": "iss_1", "title": "RuntimeError", "category": "error", "status": "unresolved", "count": 3, "culprit": "App#index"},
                "in_app_frames": [{"filename": "app.rb", "lineno": 42, "function": "index"}],
                "correlated_logs": [{"level": "error", "body": "failed"}]
            }),
            RenderView::IssueContext,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(ctx.contains("Top In-App Frames"));
        assert!(ctx.contains("Correlated Logs"));

        let endpoints = render_output(
            &json!({"items": [{"transaction": "GET /", "platform": "ruby", "rpm": 12.0, "p95_ms": 40.0, "apdex": 0.99, "user_misery": 0.01, "impact_score": 1.2}]}),
            RenderView::Endpoints,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(endpoints.contains("`GET /`"));

        let ep_detail = render_output(
            &json!({
                "transaction": "GET /",
                "count": 10,
                "p50_ms": 12.0,
                "p95_ms": 40.0,
                "segments": [{"segment": "json", "count": 10, "p95_ms": 40.0}],
                "aggregate_trace": {"tree_text": "root 10ms"}
            }),
            RenderView::EndpointDetail,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(ep_detail.contains("Aggregate Trace"));

        let node = render_output(
            &json!({"summary_text": "SELECT 1"}),
            RenderView::TraceNode,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(node.contains("SELECT 1"));

        let issues = render_output(
            &json!({"items": [{"category": "error", "title": "Boom", "count": 2, "status": "unresolved", "id": "i1"}]}),
            RenderView::Issues,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(issues.contains("**Boom**"));

        let trace = render_output(
            &json!({
                "trace_id": "t1",
                "transaction": "Orders#show",
                "duration_ms": 55.0,
                "span_count": 3,
                "has_n_plus_one": true,
                "linked_errors": [],
                "correlated_logs": [],
                "event_sequence": [{"depth": 1, "count": 4, "is_n_plus_one": true, "op": "db.sql", "description": "SELECT *", "duration_ms": 20.0}],
                "profile": {"top_functions": [{"function": "render", "self_pct": 50.0, "self_ms": 25.0, "total_pct": 80.0, "filename": "view.rb"}]}
            }),
            RenderView::Trace,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(trace.contains("[N+1]"));
        assert!(trace.contains("Top Profiled Functions"));

        let deploys = render_output(
            &json!({"items": [{"release": "app@1.0", "environment": "production", "source": "api", "git_sha": "abcdef123456", "tx_count": 100, "crash_free_rate": 0.995}]}),
            RenderView::Deploys,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(deploys.contains("99.50%"));

        let trends = render_output(
            &json!({
                "transaction": "Orders#show",
                "bucket_minutes": 5,
                "comparison": {
                    "mode": "before_after_deploy",
                    "baseline": {"p95_ms": 20.0, "rpm": 10.0, "avg_allocations": 1000},
                    "current": {"p95_ms": 60.0, "rpm": 20.0, "avg_allocations": 5000},
                    "p95_change_pct": 200.0,
                    "rpm_change_pct": 100.0
                },
                "anomalies": [{"severity": "warning", "kind": "high_allocations", "scope": "Orders#show", "detail": "spike"}]
            }),
            RenderView::Trends,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap();
        assert!(trends.contains("before_after_deploy"));
        assert!(trends.contains("Anomalies"));

        let generic = render_output(
            &json!({"中文鍵": "測試內容".repeat(10)}),
            RenderView::Queue,
            OutputFormat::Md,
            Some(25),
            false,
        )
        .unwrap();
        assert!(generic.contains("re-run with --full"));
    }

    fn issue_ctx_md(value: &Value) -> String {
        render_output(
            value,
            RenderView::IssueContext,
            OutputFormat::Md,
            None,
            false,
        )
        .unwrap()
    }

    fn base_issue() -> Value {
        json!({
            "id": "iss_1",
            "title": "Payment gateway timeout",
            "category": "error",
            "status": "unresolved",
            "count": 4,
            "culprit": null,
            "project_id": 1,
            "level": "error",
            "platform": "ruby",
            "latest_event_id": "0123456789abcdef0123456789abcdef"
        })
    }

    #[test]
    fn issue_context_md_minimal_payload_renders_exactly_two_lines() {
        let md = issue_ctx_md(&json!({
            "issue": {"id": "iss_1", "title": "Boom", "category": "error", "status": "unresolved", "count": 1},
            "event": null,
            "trace_id": null,
            "in_app_frames": [],
            "linked_trace": null,
            "correlated_logs": [],
            "next_commands": []
        }));
        assert_eq!(
            md,
            "## Issue `iss_1` — Boom\ncategory=error status=unresolved count=1 culprit=-"
        );
    }

    #[test]
    fn issue_context_md_message_event_keeps_debugging_fields() {
        let md = issue_ctx_md(&json!({
            "issue": base_issue(),
            "event": {
                "event_id": "0123456789abcdef0123456789abcdef",
                "level": "error",
                "platform": "ruby",
                "environment": "production",
                "release": "app@1.0.0",
                "server_name": "app-node-1",
                "message": "Gateway returned 504 for order 4821",
                "tags": {"region": "us-east-1", "customer_tier": "enterprise", "retries": 3},
                "request": {"method": "POST", "url": "https://web-api.example.com/orders/4821/pay"},
                "contexts": {
                    "runtime": {"name": "ruby", "version": "3.3.4", "type": "runtime"},
                    "os": {"name": "Linux"},
                    "app": {"app_name": "demo-app", "app_version": "1.0.0", "build": {"nested": true}},
                    "blob": {"deep": {"x": 1}},
                    "trace": {"trace_id": "abc"}
                }
            },
            "trace_id": null,
            "in_app_frames": [],
            "linked_trace": null,
            "correlated_logs": [],
            "next_commands": ["oxi issue resolve iss_1"]
        }));
        let expected = "## Issue `iss_1` — Payment gateway timeout\n\
category=error status=unresolved count=4 culprit=-\n\
project=1 level=error platform=ruby env=production release=app@1.0.0 server=app-node-1 event=`0123456789abcdef0123456789abcdef`\n\
tags: customer_tier=enterprise, region=us-east-1, retries=3\n\
request: POST https://web-api.example.com/orders/4821/pay\n\
contexts: app(app_name=demo-app app_version=1.0.0), os=Linux, runtime=ruby 3.3.4\n\
\n\
### Message\n\
Gateway returned 504 for order 4821\n\
\n\
### Next Commands\n\
- `oxi issue resolve iss_1`";
        assert_eq!(md, expected);
    }

    #[test]
    fn issue_context_md_full_exception_payload() {
        let md = issue_ctx_md(&json!({
            "issue": {"id": "iss_2", "title": "StatementTimeout", "category": "error", "status": "unresolved", "count": 9, "culprit": "OrdersController#create"},
            "event": {
                "event_id": "ffffffffffffffffffffffffffffffff",
                "level": "fatal",
                "platform": "python",
                "environment": "staging",
                "message": "ignored because exception wins",
                "exception": {"values": [
                    {"type": "ActiveRecord::StatementTimeout", "value": "canceling statement"},
                    {"type": "PG::QueryCanceled"},
                    {"value": "bare value"},
                    {}
                ]},
                "tags": [["host", "app-node-1"], ["browser", "Chrome"], ["bad"], [1, 2]],
                "request": {"url": "https://web-api.example.com/orders"}
            },
            "trace_id": "1234567890abcdef1234567890abcdef",
            "in_app_frames": [{"filename": "app/controllers/orders_controller.rb", "lineno": 27, "function": "create"}],
            "linked_trace": {
                "trace_id": "1234567890abcdef1234567890abcdef",
                "transaction": "OrdersController#create",
                "duration_ms": 1500.0,
                "span_count": 12,
                "has_n_plus_one": true
            },
            "correlated_logs": [{"level": "error", "body": "statement timeout"}],
            "next_commands": [
                "oxi trace 1234567890abcdef1234567890abcdef",
                "oxi issue resolve iss_2"
            ]
        }));
        let expected = "## Issue `iss_2` — StatementTimeout\n\
category=error status=unresolved count=9 culprit=OrdersController#create\n\
level=fatal platform=python env=staging event=`ffffffffffffffffffffffffffffffff` trace=`1234567890abcdef1234567890abcdef`\n\
tags: browser=Chrome, host=app-node-1\n\
request: https://web-api.example.com/orders\n\
\n\
### Exception\n\
- **ActiveRecord::StatementTimeout**: canceling statement\n\
- **PG::QueryCanceled**\n\
- bare value\n\
\n\
### Top In-App Frames\n\
- `app/controllers/orders_controller.rb`:`27` in `create`\n\
\n\
### Linked Trace\n\
- `1234567890abcdef1234567890abcdef` **OrdersController#create** (1500.00ms, spans=12, n+1=true)\n\
\n\
### Correlated Logs (1)\n\
- [error] statement timeout\n\
\n\
### Next Commands\n\
- `oxi trace 1234567890abcdef1234567890abcdef`\n\
- `oxi issue resolve iss_2`";
        assert_eq!(md, expected);
    }

    #[test]
    fn issue_context_md_message_fallbacks_and_title_dedup() {
        let render_msg = |event: Value| {
            issue_ctx_md(&json!({
                "issue": {"id": "i", "title": "Same as title", "category": "error", "status": "unresolved", "count": 1},
                "event": event
            }))
        };
        assert!(
            render_msg(json!({"message": {"formatted": "from formatted"}}))
                .ends_with("### Message\nfrom formatted")
        );
        assert!(
            render_msg(json!({"logentry": {"formatted": "from logentry formatted"}}))
                .ends_with("### Message\nfrom logentry formatted")
        );
        assert!(
            render_msg(json!({"message": "", "logentry": {"message": "from logentry message"}}))
                .ends_with("### Message\nfrom logentry message")
        );
        let same = render_msg(json!({"message": "Same as title"}));
        assert!(!same.contains("### Message"));
        let empty_exc = render_msg(json!({"exception": {"values": []}, "message": "fallback msg"}));
        assert!(empty_exc.ends_with("### Message\nfallback msg"));
        assert!(!empty_exc.contains("### Exception"));
    }

    #[test]
    fn issue_context_md_tags_cap_and_edge_shapes() {
        let tags_line = |tags: Value| {
            let md = issue_ctx_md(&json!({
                "issue": {"id": "i", "title": "t"},
                "event": {"tags": tags}
            }));
            md.lines()
                .find(|l| l.starts_with("tags: "))
                .map(str::to_owned)
        };
        let twenty: serde_json::Map<String, Value> =
            (0..20).map(|i| (format!("k{i:02}"), json!(i))).collect();
        let line = tags_line(Value::Object(twenty)).unwrap();
        assert!(line.starts_with("tags: k00=0, k01=1"));
        assert!(line.ends_with("k19=19"));
        assert!(!line.contains("more"));

        let twenty_one: Vec<Value> = (0..21)
            .rev()
            .map(|i| json!([format!("k{i:02}"), i]))
            .collect();
        let line = tags_line(Value::Array(twenty_one)).unwrap();
        assert!(line.starts_with("tags: k00=0, "));
        assert!(line.ends_with("k19=19 (+1 more)"));
        assert!(!line.contains("k20"));

        assert!(tags_line(json!({})).is_none());
        assert!(tags_line(json!([])).is_none());
        assert!(tags_line(json!("not-tags")).is_none());
        assert_eq!(
            tags_line(json!({"flag": true, "none": null})).unwrap(),
            "tags: flag=true, none="
        );
    }

    #[test]
    fn issue_context_md_request_and_contexts_edge_cases() {
        let md = issue_ctx_md(&json!({
            "issue": {"id": "i", "title": "t"},
            "event": {
                "request": {"method": "GET", "url": ""},
                "contexts": {"trace": {"trace_id": "x"}, "blob": {"deep": {"x": 1}}}
            }
        }));
        assert!(!md.contains("request:"));
        assert!(!md.contains("contexts:"));
        assert_eq!(md.lines().count(), 2);

        let md = issue_ctx_md(&json!({
            "issue": {"id": "i", "title": "t"},
            "event": {"contexts": {"device": {"model": "x1", "arch": "arm64", "type": "device"}, "gpu": {"version": "2"}}}
        }));
        assert!(md.contains("contexts: device(arch=arm64 model=x1), gpu(version=2)"));
    }

    #[test]
    fn issue_context_md_performance_issue_with_null_event() {
        let md = issue_ctx_md(&json!({
            "issue": {"id": "perf_1", "title": "N+1 Query", "category": "performance", "status": "unresolved", "count": 2, "culprit": "Orders#index", "project_id": 3},
            "event": null,
            "trace_id": "abcd",
            "linked_trace": {"trace_id": "abcd", "transaction": "Orders#index"},
            "next_commands": ["oxi trace abcd", 5]
        }));
        let expected = "## Issue `perf_1` — N+1 Query\n\
category=performance status=unresolved count=2 culprit=Orders#index\n\
project=3 trace=`abcd`\n\
\n\
### Linked Trace\n\
- `abcd` **Orders#index** (0.00ms, spans=0, n+1=false)\n\
\n\
### Next Commands\n\
- `oxi trace abcd`";
        assert_eq!(md, expected);
    }

    #[test]
    fn issue_context_md_respects_max_bytes() {
        let value = json!({
            "issue": base_issue(),
            "event": {"environment": "production", "release": "app@1.0.0", "tags": {"region": "us-east-1"}},
            "next_commands": ["oxi issue resolve iss_1"]
        });
        let md = render_output(
            &value,
            RenderView::IssueContext,
            OutputFormat::Md,
            Some(120),
            false,
        )
        .unwrap();
        assert!(md.contains("(truncated at "));
        assert!(md.starts_with("## Issue `iss_1`"));
        let full = render_output(
            &value,
            RenderView::IssueContext,
            OutputFormat::Md,
            Some(120),
            true,
        )
        .unwrap();
        assert!(full.contains("tags: region=us-east-1"));
        assert!(full.contains("### Next Commands"));
    }

    #[test]
    fn issue_context_md_from_real_store_renders_event_fields() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = oxi_catalog::Store::open(tmp.path()).unwrap();
        store
            .ingest(vec![json!({
                "event_id": "0123456789abcdef0123456789abcdef",
                "level": "error",
                "platform": "ruby",
                "environment": "production",
                "release": "app@1.0.0",
                "server_name": "app-node-1",
                "logentry": {"formatted": "Payment gateway timeout for order 4821"},
                "tags": {"region": "us-east-1", "feature": "checkout"},
                "request": {"method": "POST", "url": "https://web-api.example.com/orders/4821/pay"},
                "contexts": {"runtime": {"name": "ruby", "version": "3.3.4"}}
            })])
            .unwrap();
        let issues = store
            .issues_filtered(&oxi_catalog::IssueListQuery {
                project_id: Some(1),
                status: None,
                category: None,
                limit: 10,
                offset: 0,
            })
            .unwrap();
        let id = issues["items"][0]["id"].as_str().unwrap().to_owned();
        let ctx = store.issue_context(&id).unwrap().unwrap();
        assert!(ctx["in_app_frames"].as_array().unwrap().is_empty());
        assert!(ctx["correlated_logs"].as_array().unwrap().is_empty());
        let md = issue_ctx_md(&ctx);
        assert!(md.contains("project=1 level=error platform=ruby env=production release=app@1.0.0 server=app-node-1 event=`0123456789abcdef0123456789abcdef`"), "{md}");
        assert!(
            md.contains("tags: feature=checkout, region=us-east-1"),
            "{md}"
        );
        assert!(
            md.contains("request: POST https://web-api.example.com/orders/4821/pay"),
            "{md}"
        );
        assert!(md.contains("contexts: runtime=ruby 3.3.4"), "{md}");
        assert!(
            md.contains(&format!("### Next Commands\n- `oxi issue resolve {id}`")),
            "{md}"
        );
    }

    #[test]
    fn issue_context_md_sanitizes_multiline_and_oversized_event_fields() {
        let long_tag = "t".repeat(ISSUE_CONTEXT_MAX_INLINE_CHARS + 40);
        let long_url = format!(
            "https://web-api.example.com/search?q={}",
            "x".repeat(ISSUE_CONTEXT_MAX_DETAIL_CHARS + 40)
        );
        let long_msg = "m".repeat(ISSUE_CONTEXT_MAX_MESSAGE_CHARS + 50);

        let exc_md = issue_ctx_md(&json!({
            "issue": {
                "id": "iss_san",
                "title": "Line1\r\n### Fake Title",
                "category": "error",
                "status": "unresolved",
                "count": 1,
                "culprit": "Ctrl#act\n### Fake Culprit"
            },
            "event": {
                "release": "app@1.0\r\n### Fake Heading`backtick`",
                "tags": {
                    "note": "line1\r\n### Fake Tag\tline2",
                    "long": long_tag
                },
                "request": {
                    "method": "GET\nPOST",
                    "url": long_url
                },
                "contexts": {
                    "os": {"name": "Linux\n6.8", "version": "1\t`2`"},
                    "custom": {"detail": "a\r\nb"}
                },
                "exception": {
                    "values": [{"type": "Err\n### Fake", "value": "boom\r\n### Injected"}]
                }
            },
            "in_app_frames": [{"filename": "app/main.rb", "lineno": 10, "function": "run"}],
            "next_commands": ["oxi issue resolve iss_san"]
        }));
        assert!(!exc_md.contains("\n### Fake"), "{exc_md}");
        assert!(!exc_md.contains("\n### Injected"), "{exc_md}");
        assert!(
            !exc_md
                .lines()
                .any(|l| l.starts_with("### Fake") || l.starts_with("### Injected")),
            "{exc_md}"
        );
        assert!(
            exc_md.contains("## Issue `iss_san` — Line1 ### Fake Title\n"),
            "{exc_md}"
        );
        assert!(
            exc_md.contains("culprit=Ctrl#act ### Fake Culprit\n"),
            "{exc_md}"
        );
        assert!(
            exc_md.contains("release=app@1.0 ### Fake Heading'backtick'\n"),
            "{exc_md}"
        );
        assert!(exc_md.contains("note=line1 ### Fake Tag line2"), "{exc_md}");
        assert!(
            exc_md.contains(&format!(
                "long={}…",
                "t".repeat(ISSUE_CONTEXT_MAX_INLINE_CHARS)
            )),
            "{exc_md}"
        );
        assert!(
            exc_md
                .lines()
                .any(|l| l.starts_with("request: GET POST https://") && l.ends_with('…')),
            "{exc_md}"
        );
        assert!(
            exc_md.contains("contexts: custom(detail=a b), os=Linux 6.8 1 '2'\n"),
            "{exc_md}"
        );
        assert!(
            exc_md.contains("- **Err ### Fake**: boom ### Injected\n"),
            "{exc_md}"
        );
        assert!(exc_md.contains("### Top In-App Frames"), "{exc_md}");
        assert!(exc_md.contains("### Next Commands"), "{exc_md}");

        let msg_md = issue_ctx_md(&json!({
            "issue": {"id": "iss_msg", "title": "Short title", "category": "error", "status": "unresolved", "count": 1},
            "event": {"message": long_msg},
            "in_app_frames": [{"filename": "app/main.rb", "lineno": 10, "function": "run"}],
            "next_commands": ["oxi issue resolve iss_msg"]
        }));
        assert!(
            msg_md.contains(&format!(
                "### Message\n{}…\n",
                "m".repeat(ISSUE_CONTEXT_MAX_MESSAGE_CHARS)
            )),
            "{msg_md}"
        );
        assert!(msg_md.contains("### Top In-App Frames"), "{msg_md}");
        assert!(msg_md.contains("### Next Commands"), "{msg_md}");
    }
}
