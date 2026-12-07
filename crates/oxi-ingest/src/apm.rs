//! Sentry transaction extraction, interval-union span breakdown, SQL
//! normalization / N+1 detection, and compact 64-bucket latency histograms.

use crate::{
    DecodeError,
    dialect::{self, CanonicalCategory},
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;

pub const MAX_SQL_LEN: usize = 512;
pub const MAX_SPANS_PER_TX: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LatencyHistogram {
    pub buckets: [u32; 64],
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self { buckets: [0; 64] }
    }
}

impl LatencyHistogram {
    pub fn record_us(&mut self, us: u64) {
        self.record_us_weighted(us, 1);
    }

    pub fn record_us_weighted(&mut self, us: u64, weight: u32) {
        let idx = bucket_for_us(us);
        self.buckets[idx] = self.buckets[idx].saturating_add(weight.max(1));
    }

    pub fn merge(&mut self, other: &Self) {
        for (dst, src) in self.buckets.iter_mut().zip(other.buckets.iter()) {
            *dst = dst.saturating_add(*src);
        }
    }

    pub fn total_count(&self) -> u64 {
        self.buckets.iter().map(|&c| u64::from(c)).sum()
    }

    pub fn to_bytes(&self) -> [u8; 256] {
        let mut out = [0u8; 256];
        for (i, &count) in self.buckets.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&count.to_le_bytes());
        }
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != 256 {
            return None;
        }
        let mut buckets = [0u32; 64];
        for (i, chunk) in bytes.as_chunks::<4>().0.iter().enumerate() {
            buckets[i] = u32::from_le_bytes(*chunk);
        }
        Some(Self { buckets })
    }

    pub fn quantile_ms(&self, q: f64) -> f64 {
        let total = self.total_count();
        if total == 0 {
            return 0.0;
        }
        let q = q.clamp(0.0, 1.0);
        let target = (total as f64) * q;
        let mut cum = 0u64;
        for (idx, &count) in self.buckets.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let next_cum = cum + u64::from(count);
            if (next_cum as f64) >= target || next_cum == total {
                let (lo, hi) = bucket_bounds_us(idx);
                let frac = ((target - cum as f64) / f64::from(count)).clamp(0.0, 1.0);
                let us = if hi == u64::MAX {
                    lo as f64 * (1.0 + frac * 0.25)
                } else {
                    lo as f64 + (hi - lo) as f64 * frac
                };
                return (us / 1000.0 * 1000.0).round() / 1000.0;
            }
            cum = next_cum;
        }
        0.0
    }

    /// Return non-empty buckets (plus surrounding context) for latency histogram UI.
    pub fn distribution(&self) -> Vec<Value> {
        self.buckets
            .iter()
            .enumerate()
            .filter(|&(_, &c)| c > 0)
            .map(|(idx, &count)| {
                let (lo, hi) = bucket_bounds_us(idx);
                json!({
                    "bucket": idx,
                    "min_ms": lo as f64 / 1000.0,
                    "max_ms": if hi == u64::MAX { Value::Null } else { json!(hi as f64 / 1000.0) },
                    "count": count,
                })
            })
            .collect()
    }

    pub fn count_above_us(&self, threshold_us: u64) -> f64 {
        let mut above = 0.0;
        for (idx, &count) in self.buckets.iter().enumerate() {
            if count == 0 {
                continue;
            }
            let (lo, hi) = bucket_bounds_us(idx);
            if lo >= threshold_us {
                above += f64::from(count);
            } else if hi > threshold_us {
                let frac = (hi - threshold_us) as f64 / (hi - lo) as f64;
                above += f64::from(count) * frac.clamp(0.0, 1.0);
            }
        }
        above
    }

    pub fn count_le_us(&self, threshold_us: u64) -> f64 {
        (self.total_count() as f64 - self.count_above_us(threshold_us)).max(0.0)
    }

    /// Sentry-compatible User Misery ratio over threshold_us (typically 1200ms).
    pub fn user_misery(&self, threshold_us: u64) -> f64 {
        let total = self.total_count();
        if total == 0 {
            return 0.0;
        }
        let miserable = self.count_above_us(threshold_us);
        (miserable + 5.0) / (total as f64 + 100.0)
    }

    /// Standard Apdex score with satisfied target `satisfied_us` (e.g. 300ms) and tolerating <= 4T.
    pub fn apdex(&self, satisfied_us: u64) -> f64 {
        let total = self.total_count();
        if total == 0 {
            return 1.0;
        }
        let tolerating_us = satisfied_us.saturating_mul(4);
        let satisfied = self.count_le_us(satisfied_us);
        let le_tolerating = self.count_le_us(tolerating_us);
        let tolerating = (le_tolerating - satisfied).max(0.0);
        ((satisfied + 0.5 * tolerating) / (total as f64)).clamp(0.0, 1.0)
    }
}

pub fn bucket_for_us(us: u64) -> usize {
    if us < 128 {
        return 0;
    }
    if us < 4_194_304 {
        // 128 = 1 << 7; bit position 7 maps to octave 0.
        let bit = 63 - us.leading_zeros() as usize;
        let octave = bit - 7;
        let base = 128u64 << octave;
        let step = base >> 2;
        let sub = ((us - base) / step).min(3) as usize;
        return 1 + octave * 4 + sub;
    }
    if us < 10_000_000 {
        61
    } else if us < 30_000_000 {
        62
    } else {
        63
    }
}

pub fn bucket_bounds_us(idx: usize) -> (u64, u64) {
    match idx {
        0 => (0, 128),
        1..=60 => {
            let octave = (idx - 1) / 4;
            let sub = (idx - 1) % 4;
            let base = 128u64 << octave;
            let step = base >> 2;
            let lo = base + (sub as u64) * step;
            (lo, lo + step)
        }
        61 => (4_194_304, 10_000_000),
        62 => (10_000_000, 30_000_000),
        _ => (30_000_000, u64::MAX),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlGroupSummary {
    pub fingerprint: String,
    pub sample_sql: String,
    pub source_location: Option<String>,
    pub call_stack: Vec<String>,
    pub exec_count: u64,
    pub sum_duration_us: u64,
    pub is_n_plus_one: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EndpointNaming {
    #[default]
    Handler,
    Route,
}

impl EndpointNaming {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "handler" => Some(Self::Handler),
            "route" => Some(Self::Route),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Handler => "handler",
            Self::Route => "route",
        }
    }
}

pub fn normalize_sample_rate(raw: Option<f64>) -> (f64, f64) {
    if let Some(r) = raw
        && r.is_finite()
        && r > 0.0
        && r <= 1.0
    {
        let rate = r.clamp(1e-6, 1.0);
        let weight = (1.0 / rate).clamp(1.0, 1_000_000.0);
        (rate, weight)
    } else {
        (1.0, 1.0)
    }
}

pub fn sample_weight_to_hist_units(sample_weight: f64) -> u32 {
    if !sample_weight.is_finite() || sample_weight <= 1.0 {
        1
    } else {
        (sample_weight.round() as u64).clamp(1, 1_000_000) as u32
    }
}

pub(crate) fn parse_json_f64(v: &Value) -> Option<f64> {
    if let Some(n) = v.as_f64() {
        return Some(n);
    }
    v.as_str().and_then(|s| s.trim().parse::<f64>().ok())
}

const HTTP_ROUTE_VERBS: &[&str] = &["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"];

pub fn looks_like_http_route(name: &str) -> bool {
    let trimmed = name.trim();
    let Some((verb, rest)) = trimmed.split_once(' ') else {
        return false;
    };
    let rest = rest.trim_start();
    HTTP_ROUTE_VERBS
        .iter()
        .any(|v| verb.eq_ignore_ascii_case(v))
        && (rest.starts_with('/') || rest.starts_with("http"))
}

pub fn is_low_cardinality_http_placeholder(name: &str) -> bool {
    let upper = name.trim().to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "" | "<UNLABELED>"
            | "HTTP"
            | "GET"
            | "POST"
            | "PUT"
            | "PATCH"
            | "DELETE"
            | "HEAD"
            | "OPTIONS"
            | "HTTP GET"
            | "HTTP POST"
            | "HTTP PUT"
            | "HTTP PATCH"
            | "HTTP DELETE"
            | "HTTP HEAD"
            | "HTTP OPTIONS"
    )
}

fn is_dynamic_path_segment(seg: &str) -> bool {
    if seg.is_empty() {
        return false;
    }
    if seg.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    if seg.len() == 36
        && seg.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
    {
        return true;
    }
    seg.len() >= 16
        && seg.bytes().all(|b| b.is_ascii_hexdigit())
        && seg.bytes().any(|b| b.is_ascii_digit())
}

pub fn normalize_url_path_template(raw_url_or_path: &str) -> Option<String> {
    let trimmed = raw_url_or_path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let after_scheme = if let Some(rest) = trimmed.strip_prefix("https://") {
        rest.find('/').map(|i| &rest[i..]).unwrap_or("/")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        rest.find('/').map(|i| &rest[i..]).unwrap_or("/")
    } else {
        trimmed
    };
    let path_only = after_scheme.split(['?', '#']).next().unwrap_or("").trim();
    if !path_only.starts_with('/') {
        return None;
    }
    if path_only == "/" {
        return Some("/".to_owned());
    }
    let parts: Vec<&str> = path_only
        .split('/')
        .filter(|s| !s.is_empty())
        .map(|seg| {
            if is_dynamic_path_segment(seg) {
                ":id"
            } else {
                seg
            }
        })
        .collect();
    if parts.is_empty() {
        Some("/".to_owned())
    } else {
        Some(format!("/{}", parts.join("/")))
    }
}

pub(crate) fn format_http_route(method: Option<&str>, route_or_path: &str) -> Option<String> {
    let route = route_or_path.trim();
    if route.is_empty() {
        return None;
    }
    if looks_like_http_route(route) {
        if let Some((verb, rest)) = route.split_once(' ') {
            return Some(format!(
                "{} {}",
                verb.to_ascii_uppercase(),
                rest.trim_start()
            ));
        }
        return Some(route.to_owned());
    }
    if let Some(m) = method.map(str::trim).filter(|s| !s.is_empty()) {
        Some(format!("{} {route}", m.to_ascii_uppercase()))
    } else {
        Some(route.to_owned())
    }
}

pub fn format_code_handler(namespace: &str, function: &str, platform: &str) -> Option<String> {
    let ns = namespace.trim();
    let func = function.trim();
    if ns.is_empty() || func.is_empty() {
        return None;
    }
    if func.starts_with('#') || func.starts_with('.') || func.starts_with("::") {
        return Some(format!("{ns}{func}"));
    }
    if (func.contains('#') || func.contains("::")) && func.starts_with(ns) {
        return Some(func.to_owned());
    }
    let joiner = if platform.eq_ignore_ascii_case("ruby") || ns.contains("::") {
        '#'
    } else {
        '.'
    };
    Some(format!("{ns}{joiner}{func}"))
}

#[derive(Clone, Debug)]
pub struct ExtractedTransaction {
    pub event_id: String,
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
    pub is_error: bool,
    pub timestamp_ms: i64,
    pub duration_us: u64,
    pub sample_rate: f64,
    pub sample_weight: f64,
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
    pub sql_groups: Vec<SqlGroupSummary>,
    pub raw_payload: Vec<u8>,
}

impl ExtractedTransaction {
    pub fn apply_endpoint_naming(&mut self, naming: EndpointNaming) {
        if self.transaction_name.starts_with("graphql:") {
            return;
        }
        let chosen = match naming {
            EndpointNaming::Handler => self
                .handler_name
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(self.route_name.as_deref().filter(|s| !s.is_empty())),
            EndpointNaming::Route => self
                .route_name
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(self.handler_name.as_deref().filter(|s| !s.is_empty())),
        };
        if let Some(name) = chosen {
            self.transaction_name = name.chars().take(240).collect();
        }
    }
}

#[derive(Clone, Debug)]
pub struct SessionBucket {
    pub release: String,
    pub environment: String,
    pub bucket_minute: i64,
    pub total: u64,
    pub errored: u64,
    pub crashed: u64,
    pub abnormal: u64,
}

#[derive(Clone, Debug)]
pub struct ExtractedCheckIn {
    pub check_in_id: String,
    pub monitor_slug: String,
    pub status: String,
    pub duration_ms: Option<f64>,
    pub environment: String,
    pub release_name: Option<String>,
    pub timestamp_ms: i64,
    pub schedule_type: Option<String>,
    pub schedule_value: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ClientReport {
    pub timestamp: Option<EpochMicros>,
    #[serde(default)]
    pub discarded_events: Vec<DiscardedEvent>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiscardedEvent {
    pub reason: String,
    pub category: String,
    pub quantity: u64,
}

pub fn extract_client_report(payload: &[u8]) -> Result<ClientReport, DecodeError> {
    if payload.len() > 64 * 1024 {
        return Err(DecodeError("client report exceeds 64 KiB"));
    }
    serde_json::from_slice(payload).map_err(|_| DecodeError("invalid JSON"))
}

pub fn extract_session(payload: &[u8]) -> Result<Option<SessionBucket>, DecodeError> {
    if payload.len() > 64 * 1024 {
        return Err(DecodeError("session exceeds 64 KiB"));
    }
    #[derive(Deserialize)]
    struct RawSessionAttrs {
        release: Option<String>,
        environment: Option<String>,
    }
    #[derive(Deserialize)]
    struct RawSession {
        init: Option<bool>,
        started: Option<EpochMicros>,
        timestamp: Option<EpochMicros>,
        status: Option<String>,
        errors: Option<u64>,
        release: Option<String>,
        environment: Option<String>,
        attrs: Option<RawSessionAttrs>,
    }
    let raw: RawSession =
        serde_json::from_slice(payload).map_err(|_| DecodeError("invalid session JSON"))?;
    let release = raw
        .attrs
        .as_ref()
        .and_then(|a| a.release.as_deref())
        .or(raw.release.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unreleased")
        .chars()
        .take(128)
        .collect::<String>();
    let environment = raw
        .attrs
        .as_ref()
        .and_then(|a| a.environment.as_deref())
        .or(raw.environment.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("production")
        .chars()
        .take(64)
        .collect::<String>();
    let status = raw.status.as_deref().unwrap_or("ok");
    let init = raw.init.unwrap_or(false);
    let crashed = u64::from(status == "crashed");
    let abnormal = u64::from(status == "abnormal");
    let errored = u64::from(
        crashed > 0 || abnormal > 0 || status == "errored" || raw.errors.unwrap_or(0) > 0,
    );
    let total =
        u64::from(init || matches!(status, "ok" | "exited" | "crashed" | "abnormal" | "errored"));
    if total == 0 && errored == 0 && crashed == 0 && abnormal == 0 {
        return Ok(None);
    }
    let ts_ms = raw
        .started
        .or(raw.timestamp)
        .map(|t| t.0 / 1000)
        .unwrap_or_else(now_millis);
    Ok(Some(SessionBucket {
        release,
        environment,
        bucket_minute: ts_ms.div_euclid(60_000),
        total,
        errored,
        crashed,
        abnormal,
    }))
}

pub fn extract_sessions(payload: &[u8]) -> Result<Vec<SessionBucket>, DecodeError> {
    if payload.len() > 256 * 1024 {
        return Err(DecodeError("sessions exceeds 256 KiB"));
    }
    #[derive(Deserialize)]
    struct RawAttrs {
        release: Option<String>,
        environment: Option<String>,
    }
    #[derive(Deserialize)]
    struct RawAggregate {
        started: Option<EpochMicros>,
        exited: Option<u64>,
        errored: Option<u64>,
        crashed: Option<u64>,
        abnormal: Option<u64>,
    }
    #[derive(Deserialize)]
    struct RawSessions {
        attrs: Option<RawAttrs>,
        release: Option<String>,
        environment: Option<String>,
        #[serde(default)]
        aggregates: Vec<RawAggregate>,
    }
    let raw: RawSessions =
        serde_json::from_slice(payload).map_err(|_| DecodeError("invalid sessions JSON"))?;
    let release = raw
        .attrs
        .as_ref()
        .and_then(|a| a.release.as_deref())
        .or(raw.release.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unreleased")
        .chars()
        .take(128)
        .collect::<String>();
    let environment = raw
        .attrs
        .as_ref()
        .and_then(|a| a.environment.as_deref())
        .or(raw.environment.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("production")
        .chars()
        .take(64)
        .collect::<String>();
    let mut out = Vec::with_capacity(raw.aggregates.len());
    for agg in raw.aggregates {
        let exited = agg.exited.unwrap_or(0);
        let errored = agg.errored.unwrap_or(0);
        let crashed = agg.crashed.unwrap_or(0);
        let abnormal = agg.abnormal.unwrap_or(0);
        let total = exited
            .saturating_add(errored)
            .saturating_add(crashed)
            .saturating_add(abnormal);
        if total == 0 {
            continue;
        }
        let ts_ms = agg.started.map(|t| t.0 / 1000).unwrap_or_else(now_millis);
        out.push(SessionBucket {
            release: release.clone(),
            environment: environment.clone(),
            bucket_minute: ts_ms.div_euclid(60_000),
            total,
            errored,
            crashed,
            abnormal,
        });
    }
    Ok(out)
}

pub fn extract_check_in(payload: &[u8]) -> Result<ExtractedCheckIn, DecodeError> {
    if payload.len() > 64 * 1024 {
        return Err(DecodeError("check_in exceeds 64 KiB"));
    }
    #[derive(Deserialize)]
    struct RawSchedule {
        #[serde(rename = "type")]
        kind: Option<String>,
        value: Option<Value>,
    }
    #[derive(Deserialize)]
    struct RawMonitorConfig {
        schedule: Option<RawSchedule>,
    }
    #[derive(Deserialize)]
    struct RawCheckIn {
        check_in_id: Option<String>,
        monitor_slug: Option<String>,
        status: Option<String>,
        duration: Option<f64>,
        environment: Option<String>,
        release: Option<String>,
        timestamp: Option<EpochMicros>,
        monitor_config: Option<RawMonitorConfig>,
    }
    let raw: RawCheckIn =
        serde_json::from_slice(payload).map_err(|_| DecodeError("invalid check_in JSON"))?;
    let monitor_slug = raw
        .monitor_slug
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(DecodeError("missing monitor_slug"))?
        .chars()
        .take(128)
        .collect::<String>();
    let status = raw
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("ok")
        .chars()
        .take(32)
        .collect::<String>();
    let check_in_id = match raw.check_in_id.as_deref() {
        Some(id) => uuid::Uuid::parse_str(id)
            .map(|u| u.simple().to_string())
            .unwrap_or_else(|_| uuid::Uuid::new_v4().simple().to_string()),
        None => uuid::Uuid::new_v4().simple().to_string(),
    };
    let environment = raw
        .environment
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("production")
        .chars()
        .take(64)
        .collect::<String>();
    let release_name = raw
        .release
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(128).collect());
    let timestamp_ms = raw.timestamp.map(|t| t.0 / 1000).unwrap_or_else(now_millis);
    let duration_ms = raw
        .duration
        .filter(|d| d.is_finite() && *d >= 0.0)
        .map(|d| d * 1000.0);
    let schedule_type = raw
        .monitor_config
        .as_ref()
        .and_then(|c| c.schedule.as_ref())
        .and_then(|s| s.kind.clone());
    let schedule_value = raw
        .monitor_config
        .as_ref()
        .and_then(|c| c.schedule.as_ref())
        .and_then(|s| s.value.as_ref())
        .map(|v| match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        });
    Ok(ExtractedCheckIn {
        check_in_id,
        monitor_slug,
        status,
        duration_ms,
        environment,
        release_name,
        timestamp_ms,
        schedule_type,
        schedule_value,
    })
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn extract_transaction(
    payload: &[u8],
    envelope_header: &Value,
) -> Result<ExtractedTransaction, DecodeError> {
    let raw: RawTransaction =
        serde_json::from_slice(payload).map_err(|_| DecodeError("invalid transaction JSON"))?;

    let raw_id = raw
        .event_id
        .as_deref()
        .or_else(|| envelope_header.get("event_id").and_then(Value::as_str));
    let event_id = match raw_id {
        Some(id) => uuid::Uuid::parse_str(id)
            .map_err(|_| DecodeError("invalid event_id"))?
            .simple()
            .to_string(),
        None => uuid::Uuid::new_v4().simple().to_string(),
    };

    let start_us = raw.start_timestamp.map(|t| t.0);
    let end_us = raw.timestamp.map(|t| t.0);
    let (timestamp_ms, duration_us) = match (start_us, end_us) {
        (Some(s), Some(e)) => (e / 1000, e.saturating_sub(s).max(0) as u64),
        (None, Some(e)) => (e / 1000, 0),
        (Some(s), None) => (s / 1000, 0),
        (None, None) => {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            (now_ms, 0)
        }
    };

    let trace_ctx = raw.contexts.as_ref().and_then(|c| c.trace.as_ref());
    let trace_id = trace_ctx
        .and_then(|t| t.trace_id.as_deref())
        .map(normalize_hex_id);
    let op = trace_ctx
        .and_then(|t| t.op.as_deref())
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_owned();
    let status = trace_ctx
        .and_then(|t| t.status.as_deref())
        .filter(|s| !s.is_empty())
        .unwrap_or("ok")
        .to_owned();

    let http_status = raw
        .contexts
        .as_ref()
        .and_then(|c| c.response.as_ref())
        .and_then(|r| r.status_code)
        .unwrap_or(200);
    let is_error = !matches!(status.as_str(), "" | "ok" | "cancelled") || http_status >= 500;

    let raw_tx_name = raw
        .transaction
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("<unlabeled>");
    let (base_tx_name, inline_seg) = dialect::split_inline_segment(raw_tx_name);
    let platform = raw
        .platform
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_ascii_lowercase()
        .chars()
        .take(32)
        .collect::<String>();

    let raw_sample_rate = envelope_header
        .pointer("/trace/sample_rate")
        .and_then(parse_json_f64)
        .or_else(|| {
            trace_ctx.and_then(|t| t.data.as_ref()).and_then(|m| {
                [
                    "oxiscope.sample_rate",
                    "sentry.sample_rate",
                    "sample_rate",
                    "sampling.probability",
                ]
                .into_iter()
                .find_map(|k| m.get(k).and_then(parse_json_f64))
            })
        })
        .or_else(|| {
            ["oxiscope.sample_rate", "sentry.sample_rate", "sample_rate"]
                .into_iter()
                .find_map(|k| raw.tags.get(k).and_then(parse_json_f64))
        });
    let (sample_rate, sample_weight) = normalize_sample_rate(raw_sample_rate);

    let trace_data = trace_ctx.and_then(|t| t.data.as_ref());
    let tx_source_is_url = raw
        .transaction_info
        .as_ref()
        .and_then(|i| i.source.as_deref())
        .is_some_and(|s| s.eq_ignore_ascii_case("url"));
    let req_method = raw
        .request
        .as_ref()
        .and_then(|r| r.method.as_deref())
        .or_else(|| {
            trace_data
                .and_then(|m| {
                    m.get("http.request.method")
                        .or_else(|| m.get("http.method"))
                })
                .and_then(Value::as_str)
        });

    let explicit_handler = trace_data
        .and_then(|m| {
            m.get("oxiscope.handler")
                .or_else(|| m.get("http.handler"))
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| {
                    let ns = m.get("code.namespace").and_then(Value::as_str)?;
                    let fn_name = m
                        .get("code.function")
                        .or_else(|| m.get("code.function.name"))
                        .and_then(Value::as_str)?;
                    format_code_handler(ns, fn_name, &platform)
                })
        })
        .or_else(|| {
            raw.tags
                .get("oxiscope.handler")
                .or_else(|| raw.tags.get("http.handler"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    let handler_name = explicit_handler
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            if !tx_source_is_url
                && !base_tx_name.starts_with('/')
                && !looks_like_http_route(&base_tx_name)
                && !is_low_cardinality_http_placeholder(&base_tx_name)
            {
                Some(base_tx_name.chars().take(240).collect())
            } else {
                None
            }
        });

    let explicit_route = trace_data
        .and_then(|m| {
            m.get("http.route")
                .or_else(|| m.get("url.template"))
                .and_then(Value::as_str)
        })
        .or_else(|| {
            raw.tags
                .get("http.route")
                .or_else(|| raw.tags.get("url.template"))
                .and_then(Value::as_str)
        })
        .or_else(|| raw.request.as_ref().and_then(|r| r.route.as_deref()));
    let route_name = explicit_route
        .and_then(|r| format_http_route(req_method, r))
        .or_else(|| {
            if looks_like_http_route(&base_tx_name) {
                if tx_source_is_url {
                    let (verb, rest) = base_tx_name.trim().split_once(' ')?;
                    normalize_url_path_template(rest)
                        .and_then(|tpl| format_http_route(Some(verb), &tpl))
                } else {
                    format_http_route(None, &base_tx_name)
                }
            } else {
                None
            }
        })
        .or_else(|| {
            raw.request
                .as_ref()
                .and_then(|r| r.url.as_deref())
                .and_then(normalize_url_path_template)
                .and_then(|tpl| format_http_route(req_method, &tpl))
        })
        .map(|s| s.chars().take(240).collect());

    let gql_ctx = raw.contexts.as_ref().and_then(|c| c.graphql.as_ref());
    let promoted_name = promote_graphql_transaction_name(
        &base_tx_name,
        &op,
        gql_ctx.and_then(|g| g.operation_name.as_deref()),
        gql_ctx.and_then(|g| g.document.as_deref()),
        raw.spans.iter().map(|s| {
            let d = s.data.as_ref();
            (
                s.op.as_deref().unwrap_or(""),
                s.description.as_deref(),
                d.and_then(|x| x.graphql_operation_name.as_deref()),
                d.and_then(|x| x.graphql_document.as_deref()),
            )
        }),
    );
    let transaction_name: String = if promoted_name.starts_with("graphql:") {
        promoted_name
    } else {
        handler_name
            .clone()
            .or_else(|| route_name.clone())
            .unwrap_or(promoted_name)
    }
    .chars()
    .take(240)
    .collect();

    let environment = raw
        .environment
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("production")
        .chars()
        .take(64)
        .collect();
    let release_name = raw
        .release
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.chars().take(128).collect());

    let tx_start = start_us.unwrap_or_else(|| end_us.unwrap_or(0));
    let tx_end = tx_start.saturating_add(duration_us as i64);

    let span_inputs = raw.spans.iter().take(MAX_SPANS_PER_TX).map(|span| {
        let data = span.data.as_ref();
        let call_stack = data.map(extract_span_call_stack).unwrap_or_default();
        let source_location = data
            .and_then(extract_source_location)
            .or_else(|| call_stack.first().cloned());
        SpanMetricInput {
            op: span.op.as_deref().unwrap_or(""),
            explicit_category: data.and_then(|d| d.oxiscope_category.as_deref()),
            description: span.description.as_deref(),
            start_us: span.start_timestamp.map(|t| t.0),
            end_us: span.timestamp.map(|t| t.0),
            cached: data.and_then(|d| d.cached).unwrap_or(false),
            sql_override: data
                .and_then(|d| d.db_query_text.as_deref().or(d.db_statement.as_deref())),
            db_system: data.and_then(|d| d.db_system.as_deref().or(d.db_system_name.as_deref())),
            source_location,
            call_stack,
            allocations: data.map(RawSpanData::allocations).unwrap_or(0),
        }
    });
    let metrics = compute_span_metrics(span_inputs, tx_start, tx_end, duration_us);

    let tag_seg = raw
        .tags
        .get(dialect::ATTR_SEGMENT)
        .or_else(|| raw.tags.get("segment"))
        .and_then(Value::as_str);
    let response_ct = raw
        .contexts
        .as_ref()
        .and_then(|c| c.response.as_ref())
        .and_then(|r| r.headers.as_ref())
        .and_then(extract_content_type_from_headers)
        .or_else(|| {
            trace_ctx
                .and_then(|t| t.data.as_ref())
                .and_then(|m| m.get(dialect::ATTR_HTTP_RESPONSE_CONTENT_TYPE))
                .and_then(Value::as_str)
        })
        .or_else(|| {
            raw.spans.iter().find_map(|s| {
                s.data.as_ref().and_then(|d| {
                    d.http_response_content_type.as_deref().or_else(|| {
                        d.format
                            .as_ref()
                            .and_then(Value::as_str)
                            .filter(|f| *f != "*/*")
                    })
                })
            })
        });
    let segment = infer_segment(
        inline_seg.as_deref().or(tag_seg),
        is_error,
        &transaction_name,
        &op,
        response_ct,
        metrics.view_us,
    );

    let measurement_allocs = raw
        .measurements
        .as_ref()
        .and_then(|m| {
            dialect::ALLOCATION_MEASUREMENT_KEYS
                .iter()
                .find_map(|k| m.get(*k))
        })
        .and_then(|v| v.value)
        .map(|v| v.max(0.0) as u64)
        .unwrap_or(0);
    let tag_allocs = dialect::extract_allocations_from_hashmap(&raw.tags).unwrap_or(0);
    let trace_ctx_allocs = trace_ctx
        .and_then(|t| t.data.as_ref())
        .and_then(dialect::extract_allocations_from_json_map)
        .unwrap_or(0);
    let allocations = measurement_allocs
        .max(tag_allocs)
        .max(trace_ctx_allocs)
        .max(metrics.span_allocations);
    let allocations_approximate = dialect::extract_allocations_approximate_from_hashmap(&raw.tags)
        || trace_ctx
            .and_then(|t| t.data.as_ref())
            .is_some_and(dialect::extract_allocations_approximate_from_json_map);
    let measurement_gc_us = raw
        .measurements
        .as_ref()
        .and_then(|m| dialect::GC_TIME_MS_KEYS.iter().find_map(|k| m.get(*k)))
        .and_then(|v| v.value)
        .filter(|ms| ms.is_finite() && *ms >= 0.0)
        .map(|ms| (ms * 1000.0).round() as u64);
    let gc_us = measurement_gc_us
        .or_else(|| dialect::extract_gc_us_from_hashmap(&raw.tags))
        .or_else(|| {
            trace_ctx
                .and_then(|t| t.data.as_ref())
                .and_then(dialect::extract_gc_us_from_json_map)
        })
        .unwrap_or(0);
    let span_count = raw.spans.len().min(u32::MAX as usize) as u32;

    let raw_payload = if transaction_name != raw_tx_name {
        if let Ok(mut doc) = serde_json::from_slice::<Value>(payload) {
            if let Some(obj) = doc.as_object_mut() {
                obj.insert(
                    "transaction".into(),
                    Value::String(transaction_name.clone()),
                );
            }
            doc.to_string().into_bytes()
        } else {
            payload.to_vec()
        }
    } else {
        payload.to_vec()
    };

    Ok(ExtractedTransaction {
        event_id,
        trace_id,
        transaction_name,
        handler_name,
        route_name,
        segment,
        environment,
        release_name,
        platform,
        op,
        status,
        is_error,
        timestamp_ms,
        duration_us,
        sample_rate,
        sample_weight,
        db_us: metrics.db_us,
        view_us: metrics.view_us,
        cache_us: metrics.cache_us,
        http_us: metrics.http_us,
        app_us: metrics.app_us,
        span_count,
        allocations,
        allocations_approximate,
        gc_us,
        has_n_plus_one: metrics.has_n_plus_one,
        sql_groups: metrics.sql_groups,
        raw_payload,
    })
}

#[derive(Deserialize)]
#[serde(untagged)]
enum SpanV2Container {
    Batch { items: Vec<RawSpanV2> },
    Single(RawSpanV2),
}

#[derive(Deserialize)]
struct RawSpanV2 {
    name: Option<String>,
    span_id: Option<String>,
    trace_id: Option<String>,
    parent_span_id: Option<String>,
    start_timestamp: Option<EpochMicros>,
    end_timestamp: Option<EpochMicros>,
    timestamp: Option<EpochMicros>,
    is_segment: Option<bool>,
    status: Option<String>,
    op: Option<String>,
    #[serde(default)]
    attributes: serde_json::Map<String, Value>,
}

fn unwrap_span_v2_attr(v: &Value) -> &Value {
    v.get("value").unwrap_or(v)
}

fn span_v2_attr_str<'a>(attrs: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    attrs
        .get(key)
        .map(unwrap_span_v2_attr)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
}

fn span_v2_attr_u64(attrs: &serde_json::Map<String, Value>, key: &str) -> Option<u64> {
    attrs
        .get(key)
        .map(unwrap_span_v2_attr)
        .and_then(|v| match v {
            Value::Number(n) => n.as_u64(),
            Value::String(s) => s.parse().ok(),
            _ => None,
        })
}

fn span_v2_platform(sdk_name: Option<&str>, op: &str) -> String {
    if let Some(sdk) = sdk_name {
        let low = sdk.to_ascii_lowercase();
        if low.contains("browser") || low.contains("react") {
            return "javascript".into();
        }
        if low.contains("nextjs")
            || low.contains("node")
            || low.contains("bun")
            || low.contains("deno")
        {
            return "node".into();
        }
        if low.contains("ruby") || low.contains("rails") {
            return "ruby".into();
        }
        if low.contains("python") {
            return "python".into();
        }
        if low.contains("rust") {
            return "rust".into();
        }
    }
    if op == "pageload" || op == "navigation" || op.starts_with("ui.") || op.starts_with("browser.")
    {
        "javascript".into()
    } else {
        "unknown".into()
    }
}

pub fn extract_span_v2_transactions(
    payload: &[u8],
    envelope_header: &Value,
) -> Result<Vec<ExtractedTransaction>, DecodeError> {
    let container: SpanV2Container =
        serde_json::from_slice(payload).map_err(|_| DecodeError("invalid span v2 JSON"))?;
    let items = match container {
        SpanV2Container::Batch { items } => items,
        SpanV2Container::Single(s) => {
            if s.name.is_none() && s.span_id.is_none() && s.trace_id.is_none() {
                return Ok(Vec::new());
            }
            vec![s]
        }
    };
    if items.is_empty() {
        return Ok(Vec::new());
    }

    let mut groups: HashMap<String, Vec<RawSpanV2>> = HashMap::new();
    for item in items {
        let key = span_v2_attr_str(&item.attributes, "sentry.segment.id")
            .map(normalize_hex_id)
            .or_else(|| {
                if item.is_segment == Some(true) {
                    item.span_id.as_deref().map(normalize_hex_id)
                } else {
                    None
                }
            })
            .or_else(|| item.trace_id.as_deref().map(normalize_hex_id))
            .unwrap_or_else(|| "default".to_owned());
        groups.entry(key).or_default().push(item);
    }

    let header_trace = envelope_header.get("trace");
    let header_sdk = envelope_header.pointer("/sdk/name").and_then(Value::as_str);
    let header_ev_id = envelope_header.get("event_id").and_then(Value::as_str);

    let mut out = Vec::with_capacity(groups.len());
    for (seg_key, mut spans) in groups {
        let root_idx = spans
            .iter()
            .position(|s| s.is_segment == Some(true))
            .or_else(|| {
                spans.iter().position(|s| {
                    s.span_id.as_deref().map(normalize_hex_id).as_deref() == Some(seg_key.as_str())
                })
            })
            .or_else(|| spans.iter().position(|s| s.parent_span_id.is_none()))
            .unwrap_or(0);
        let root = spans.swap_remove(root_idx);

        let root_op = root
            .op
            .as_deref()
            .or_else(|| span_v2_attr_str(&root.attributes, "sentry.op"))
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_owned();
        let raw_tx_name = span_v2_attr_str(&root.attributes, "sentry.segment.name")
            .or(root.name.as_deref())
            .or_else(|| {
                spans
                    .iter()
                    .find_map(|s| span_v2_attr_str(&s.attributes, "sentry.segment.name"))
            })
            .or_else(|| {
                header_trace
                    .and_then(|t| t.get("transaction"))
                    .and_then(Value::as_str)
            })
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("<unlabeled>");
        let (base_tx_name, inline_seg) = dialect::split_inline_segment(raw_tx_name);
        let sdk_name = span_v2_attr_str(&root.attributes, "sentry.sdk.name").or(header_sdk);
        let platform = span_v2_platform(sdk_name, &root_op);
        let raw_sample_rate = envelope_header
            .pointer("/trace/sample_rate")
            .and_then(parse_json_f64)
            .or_else(|| {
                [
                    "oxiscope.sample_rate",
                    "sentry.sample_rate",
                    "sampling.probability",
                    "sample_rate",
                ]
                .into_iter()
                .find_map(|k| {
                    root.attributes
                        .get(k)
                        .map(unwrap_span_v2_attr)
                        .and_then(parse_json_f64)
                })
            });
        let (sample_rate, sample_weight) = normalize_sample_rate(raw_sample_rate);

        let v2_method = span_v2_attr_str(&root.attributes, "http.request.method")
            .or_else(|| span_v2_attr_str(&root.attributes, "http.method"));
        let explicit_v2_handler = span_v2_attr_str(&root.attributes, "oxiscope.handler")
            .or_else(|| span_v2_attr_str(&root.attributes, "http.handler"))
            .map(str::to_owned)
            .or_else(|| {
                let ns = span_v2_attr_str(&root.attributes, "code.namespace")?;
                let fn_name = span_v2_attr_str(&root.attributes, "code.function")
                    .or_else(|| span_v2_attr_str(&root.attributes, "code.function.name"))?;
                format_code_handler(ns, fn_name, &platform)
            });
        let handler_name = explicit_v2_handler
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                if !base_tx_name.starts_with('/')
                    && !looks_like_http_route(&base_tx_name)
                    && !is_low_cardinality_http_placeholder(&base_tx_name)
                {
                    Some(base_tx_name.chars().take(240).collect())
                } else {
                    None
                }
            });
        let route_name = span_v2_attr_str(&root.attributes, "http.route")
            .or_else(|| span_v2_attr_str(&root.attributes, "url.template"))
            .and_then(|r| format_http_route(v2_method, r))
            .or_else(|| {
                if looks_like_http_route(&base_tx_name) {
                    format_http_route(None, &base_tx_name)
                } else {
                    span_v2_attr_str(&root.attributes, "url.path")
                        .or_else(|| span_v2_attr_str(&root.attributes, "url.full"))
                        .and_then(normalize_url_path_template)
                        .and_then(|tpl| format_http_route(v2_method, &tpl))
                }
            })
            .map(|s| s.chars().take(240).collect());

        let promoted_name = promote_graphql_transaction_name(
            &base_tx_name,
            &root_op,
            span_v2_attr_str(&root.attributes, "graphql.operation.name"),
            span_v2_attr_str(&root.attributes, "graphql.document"),
            spans.iter().map(|s| {
                let s_op =
                    s.op.as_deref()
                        .or_else(|| span_v2_attr_str(&s.attributes, "sentry.op"))
                        .unwrap_or("");
                (
                    s_op,
                    s.name.as_deref(),
                    span_v2_attr_str(&s.attributes, "graphql.operation.name"),
                    span_v2_attr_str(&s.attributes, "graphql.document"),
                )
            }),
        );
        let transaction_name: String = if promoted_name.starts_with("graphql:") {
            promoted_name
        } else {
            handler_name
                .clone()
                .or_else(|| route_name.clone())
                .unwrap_or(promoted_name)
        }
        .chars()
        .take(240)
        .collect();
        let environment: String = span_v2_attr_str(&root.attributes, "sentry.environment")
            .or_else(|| {
                header_trace
                    .and_then(|t| t.get("environment"))
                    .and_then(Value::as_str)
            })
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("production")
            .chars()
            .take(64)
            .collect();
        let release_name: Option<String> = span_v2_attr_str(&root.attributes, "sentry.release")
            .or_else(|| {
                header_trace
                    .and_then(|t| t.get("release"))
                    .and_then(Value::as_str)
            })
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.chars().take(128).collect());
        let trace_id = root
            .trace_id
            .as_deref()
            .or_else(|| spans.iter().find_map(|s| s.trace_id.as_deref()))
            .or_else(|| {
                header_trace
                    .and_then(|t| t.get("trace_id"))
                    .and_then(Value::as_str)
            })
            .map(normalize_hex_id)
            .filter(|s| !s.is_empty());

        let root_start = root.start_timestamp.map(|t| t.0);
        let root_end = root.end_timestamp.or(root.timestamp).map(|t| t.0);
        let min_start = spans
            .iter()
            .filter_map(|s| s.start_timestamp.map(|t| t.0))
            .fold(root_start, |acc, v| Some(acc.map_or(v, |a| a.min(v))));
        let max_end = spans
            .iter()
            .filter_map(|s| s.end_timestamp.or(s.timestamp).map(|t| t.0))
            .fold(root_end, |acc, v| Some(acc.map_or(v, |a| a.max(v))));
        let tx_start = root_start
            .or(min_start)
            .unwrap_or_else(|| now_millis() * 1000);
        let tx_end = root_end.or(max_end).unwrap_or(tx_start).max(tx_start);
        let duration_us = tx_end.saturating_sub(tx_start) as u64;
        let timestamp_ms = tx_end / 1000;

        let status = root
            .status
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("ok")
            .to_owned();
        let http_status =
            span_v2_attr_u64(&root.attributes, "http.response.status_code").unwrap_or(200);
        let is_error =
            !matches!(status.as_str(), "" | "ok" | "unset" | "cancelled") || http_status >= 500;

        let child_ops: Vec<String> = spans
            .iter()
            .take(MAX_SPANS_PER_TX)
            .map(|s| {
                s.op.as_deref()
                    .or_else(|| span_v2_attr_str(&s.attributes, "sentry.op"))
                    .unwrap_or("default")
                    .to_owned()
            })
            .collect();
        let child_sources: Vec<Option<String>> = spans
            .iter()
            .take(MAX_SPANS_PER_TX)
            .map(|s| {
                let file = span_v2_attr_str(&s.attributes, "code.filepath")
                    .or_else(|| span_v2_attr_str(&s.attributes, "filepath"))?;
                let mut src = file.to_owned();
                if let Some(line) = span_v2_attr_u64(&s.attributes, "code.lineno")
                    .or_else(|| span_v2_attr_u64(&s.attributes, "lineno"))
                {
                    src.push(':');
                    src.push_str(&line.to_string());
                }
                if let Some(func) = span_v2_attr_str(&s.attributes, "code.function")
                    .or_else(|| span_v2_attr_str(&s.attributes, "function"))
                {
                    src.push_str(" in ");
                    src.push_str(func);
                }
                Some(src.chars().take(200).collect())
            })
            .collect();

        let child_stacks: Vec<Vec<String>> = spans
            .iter()
            .take(MAX_SPANS_PER_TX)
            .map(|s| {
                let mut frames = Vec::new();
                if let Some(raw_st) = s
                    .attributes
                    .get("code.stacktrace")
                    .or_else(|| s.attributes.get("call_stack"))
                {
                    push_call_stack_value(unwrap_span_v2_attr(raw_st), &mut frames);
                }
                frames
            })
            .collect();

        let metrics = compute_span_metrics(
            spans
                .iter()
                .take(MAX_SPANS_PER_TX)
                .enumerate()
                .map(|(i, s)| SpanMetricInput {
                    op: child_ops[i].as_str(),
                    explicit_category: span_v2_attr_str(&s.attributes, dialect::ATTR_CATEGORY),
                    description: s.name.as_deref(),
                    start_us: s.start_timestamp.map(|t| t.0),
                    end_us: s.end_timestamp.or(s.timestamp).map(|t| t.0),
                    cached: s
                        .attributes
                        .get("cache.hit")
                        .map(unwrap_span_v2_attr)
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    sql_override: span_v2_attr_str(&s.attributes, "db.query.text")
                        .or_else(|| span_v2_attr_str(&s.attributes, "db.statement")),
                    db_system: span_v2_attr_str(&s.attributes, "db.system")
                        .or_else(|| span_v2_attr_str(&s.attributes, "db.system.name")),
                    source_location: child_sources[i]
                        .clone()
                        .or_else(|| child_stacks[i].first().cloned()),
                    call_stack: if child_stacks[i].is_empty() {
                        child_sources[i].iter().cloned().collect()
                    } else {
                        child_stacks[i].clone()
                    },
                    allocations: dialect::extract_allocations_from_json_map(&s.attributes)
                        .unwrap_or(0),
                }),
            tx_start,
            tx_end,
            duration_us,
        );

        let event_id = header_ev_id
            .filter(|_| groups_single(&out))
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            .map(|u| u.simple().to_string())
            .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());

        let sentry_spans: Vec<Value> = spans
            .iter()
            .take(MAX_SPANS_PER_TX)
            .enumerate()
            .map(|(i, s)| {
                let st = s.start_timestamp.map(|t| (t.0 as f64) / 1_000_000.0);
                let et = s
                    .end_timestamp
                    .or(s.timestamp)
                    .map(|t| (t.0 as f64) / 1_000_000.0);
                json!({
                    "span_id": s.span_id,
                    "parent_span_id": s.parent_span_id,
                    "trace_id": s.trace_id.as_deref().or(trace_id.as_deref()),
                    "op": child_ops[i],
                    "description": s.name,
                    "start_timestamp": st,
                    "timestamp": et,
                    "data": s.attributes,
                })
            })
            .collect();

        let synthesized = json!({
            "event_id": event_id,
            "type": "transaction",
            "platform": platform,
            "transaction": transaction_name,
            "environment": environment,
            "release": release_name,
            "start_timestamp": (tx_start as f64) / 1_000_000.0,
            "timestamp": (tx_end as f64) / 1_000_000.0,
            "contexts": {
                "trace": {
                    "trace_id": trace_id,
                    "span_id": root.span_id,
                    "op": root_op,
                    "status": status,
                }
            },
            "spans": sentry_spans,
        });

        let explicit_seg = inline_seg.as_deref().or_else(|| {
            span_v2_attr_str(&root.attributes, "oxiscope.segment")
                .or_else(|| span_v2_attr_str(&root.attributes, "segment"))
        });
        let content_type = span_v2_attr_str(&root.attributes, "http.response.content_type")
            .or_else(|| span_v2_attr_str(&root.attributes, "http.response.header.content-type"))
            .or_else(|| {
                spans.iter().find_map(|s| {
                    span_v2_attr_str(&s.attributes, "http.response.content_type").or_else(|| {
                        span_v2_attr_str(&s.attributes, "format").filter(|f| *f != "*/*")
                    })
                })
            });
        let segment = infer_segment(
            explicit_seg,
            is_error,
            &transaction_name,
            &root_op,
            content_type,
            metrics.view_us,
        );

        out.push(ExtractedTransaction {
            event_id,
            trace_id,
            transaction_name,
            handler_name,
            route_name,
            segment,
            environment,
            release_name,
            platform,
            op: root_op,
            status,
            is_error,
            timestamp_ms,
            duration_us,
            sample_rate,
            sample_weight,
            db_us: metrics.db_us,
            view_us: metrics.view_us,
            cache_us: metrics.cache_us,
            http_us: metrics.http_us,
            app_us: metrics.app_us,
            span_count: (spans.len() + 1).min(u32::MAX as usize) as u32,
            allocations: dialect::extract_allocations_from_json_map(&root.attributes)
                .unwrap_or(0)
                .max(metrics.span_allocations),
            allocations_approximate: dialect::extract_allocations_approximate_from_json_map(
                &root.attributes,
            ),
            gc_us: dialect::extract_gc_us_from_json_map(&root.attributes).unwrap_or(0),
            has_n_plus_one: metrics.has_n_plus_one,
            sql_groups: metrics.sql_groups,
            raw_payload: synthesized.to_string().into_bytes(),
        });
    }
    Ok(out)
}

fn groups_single(existing: &[ExtractedTransaction]) -> bool {
    existing.is_empty()
}

pub struct SpanMetricInput<'a> {
    pub op: &'a str,
    pub explicit_category: Option<&'a str>,
    pub description: Option<&'a str>,
    pub start_us: Option<i64>,
    pub end_us: Option<i64>,
    pub cached: bool,
    pub sql_override: Option<&'a str>,
    pub db_system: Option<&'a str>,
    pub source_location: Option<String>,
    pub call_stack: Vec<String>,
    pub allocations: u64,
}

pub struct SpanMetrics {
    pub db_us: u64,
    pub view_us: u64,
    pub cache_us: u64,
    pub http_us: u64,
    pub app_us: u64,
    pub span_allocations: u64,
    pub has_n_plus_one: bool,
    pub sql_groups: Vec<SqlGroupSummary>,
}

pub fn compute_span_metrics<'a>(
    spans: impl IntoIterator<Item = SpanMetricInput<'a>>,
    tx_start: i64,
    tx_end: i64,
    duration_us: u64,
) -> SpanMetrics {
    let mut db_intervals = Vec::new();
    let mut cache_intervals = Vec::new();
    let mut http_intervals = Vec::new();
    let mut view_intervals = Vec::new();
    let mut sql_map: HashMap<String, SqlAccum> = HashMap::new();
    let mut span_allocations = 0u64;

    for span in spans {
        let cat = dialect::classify_span_category(
            span.explicit_category,
            span.op,
            span.description.unwrap_or(""),
            span.db_system,
        );
        let span_dur = if let (Some(s), Some(e)) = (span.start_us, span.end_us) {
            let s_clamped = s.clamp(tx_start, tx_end);
            let e_clamped = e.clamp(s_clamped, tx_end);
            let rel_s = (s_clamped - tx_start) as u64;
            let rel_e = (e_clamped - tx_start) as u64;
            if rel_e > rel_s {
                match cat {
                    CanonicalCategory::Db => db_intervals.push((rel_s, rel_e)),
                    CanonicalCategory::Cache => cache_intervals.push((rel_s, rel_e)),
                    CanonicalCategory::Http => http_intervals.push((rel_s, rel_e)),
                    CanonicalCategory::View => view_intervals.push((rel_s, rel_e)),
                    CanonicalCategory::Mw | CanonicalCategory::App => {}
                }
            }
            e.saturating_sub(s).max(0) as u64
        } else {
            0
        };

        span_allocations = span_allocations.saturating_add(span.allocations);

        let is_sql = dialect::is_sql_query_span(span.op, span.db_system);
        if is_sql
            && !span.cached
            && let Some(raw_sql) = span
                .sql_override
                .filter(|s| !s.trim().is_empty())
                .or(span.description)
            && !is_non_query_sql(raw_sql)
        {
            let norm = normalize_sql(raw_sql);
            if !norm.is_empty() {
                let fp = sql_fingerprint(&norm);
                let mut stack = span.call_stack;
                if stack.is_empty()
                    && let Some(src) = span.source_location.as_ref()
                {
                    stack.push(src.clone());
                }
                let entry = sql_map.entry(fp).or_insert_with(|| SqlAccum {
                    sample_sql: norm,
                    source_location: span.source_location.clone(),
                    call_stack: stack.clone(),
                    exec_count: 0,
                    sum_duration_us: 0,
                });
                entry.exec_count += 1;
                entry.sum_duration_us = entry.sum_duration_us.saturating_add(span_dur);
                if entry.source_location.is_none() && span.source_location.is_some() {
                    entry.source_location = span.source_location;
                }
                if entry.call_stack.len() <= 1 && stack.len() > entry.call_stack.len() {
                    entry.call_stack = stack;
                }
            }
        }
    }

    let db_union = merge_intervals(db_intervals);
    let cache_union = merge_intervals(cache_intervals);
    let http_union = merge_intervals(http_intervals);
    let view_union = merge_intervals(view_intervals);

    let db_us = intervals_len(&db_union);
    let mut occupied = db_union;

    let cache_excl = subtract_intervals(&cache_union, &occupied);
    let cache_us = intervals_len(&cache_excl);
    occupied = union_intervals(occupied, cache_excl);

    let http_excl = subtract_intervals(&http_union, &occupied);
    let http_us = intervals_len(&http_excl);
    occupied = union_intervals(occupied, http_excl);

    let view_excl = subtract_intervals(&view_union, &occupied);
    let view_us = intervals_len(&view_excl);

    let accounted = db_us + cache_us + http_us + view_us;
    let app_us = duration_us.saturating_sub(accounted);

    let mut has_n_plus_one = false;
    let mut sql_groups: Vec<SqlGroupSummary> = sql_map
        .into_iter()
        .map(|(fingerprint, acc)| {
            let is_n_plus_one =
                acc.exec_count >= 5 && (acc.sum_duration_us >= 2_000 || acc.exec_count >= 10);
            if is_n_plus_one {
                has_n_plus_one = true;
            }
            SqlGroupSummary {
                fingerprint,
                sample_sql: acc.sample_sql,
                source_location: acc.source_location,
                call_stack: acc.call_stack,
                exec_count: acc.exec_count,
                sum_duration_us: acc.sum_duration_us,
                is_n_plus_one,
            }
        })
        .collect();
    sql_groups.sort_by_key(|a| std::cmp::Reverse(a.sum_duration_us));

    SpanMetrics {
        db_us,
        view_us,
        cache_us,
        http_us,
        app_us,
        span_allocations,
        has_n_plus_one,
        sql_groups,
    }
}

fn is_non_query_sql(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    let upper: String = trimmed
        .chars()
        .take(12)
        .collect::<String>()
        .to_ascii_uppercase();
    upper.starts_with("BEGIN")
        || upper.starts_with("COMMIT")
        || upper.starts_with("ROLLBACK")
        || upper.starts_with("SAVEPOINT")
        || upper.starts_with("RELEASE ")
        || upper.starts_with("PRAGMA ")
        || upper == "SCHEMA"
}

fn extract_source_location(data: &RawSpanData) -> Option<String> {
    if let Some(loc) = data.source.as_deref().filter(|s| !s.is_empty()) {
        return Some(loc.chars().take(200).collect());
    }
    let file = data
        .filepath
        .as_deref()
        .or(data.code_filepath.as_deref())
        .filter(|s| !s.is_empty())?;
    let line = data.lineno.or(data.code_lineno);
    let func = data
        .function
        .as_deref()
        .or(data.code_function.as_deref())
        .filter(|s| !s.is_empty());
    let mut out = file.to_owned();
    if let Some(line) = line {
        out.push(':');
        out.push_str(&line.to_string());
    }
    if let Some(func) = func {
        out.push_str(" in ");
        out.push_str(func);
    }
    Some(out.chars().take(200).collect())
}

pub fn push_call_stack_value(raw: &Value, out: &mut Vec<String>) {
    const MAX_FRAMES: usize = 16;
    if out.len() >= MAX_FRAMES {
        return;
    }
    match raw {
        Value::String(s) => {
            for line in s.lines() {
                if out.len() >= MAX_FRAMES {
                    break;
                }
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    let item: String = trimmed.chars().take(200).collect();
                    if !out.contains(&item) {
                        out.push(item);
                    }
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                if out.len() >= MAX_FRAMES {
                    break;
                }
                if let Some(s) = item.as_str() {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        let line: String = trimmed.chars().take(200).collect();
                        if !out.contains(&line) {
                            out.push(line);
                        }
                    }
                } else if let Some(line) = format_stack_frame_obj(item)
                    && !out.contains(&line)
                {
                    out.push(line);
                }
            }
        }
        Value::Object(map) => {
            if let Some(frames) = map.get("frames").and_then(Value::as_array) {
                // Sentry stacktrace frames are oldest->newest; reverse to inner/callsite first.
                for item in frames.iter().rev() {
                    if out.len() >= MAX_FRAMES {
                        break;
                    }
                    if let Some(line) = format_stack_frame_obj(item)
                        && !out.contains(&line)
                    {
                        out.push(line);
                    }
                }
            }
        }
        _ => {}
    }
}

fn format_stack_frame_obj(v: &Value) -> Option<String> {
    let file = v
        .get("filename")
        .or_else(|| v.get("abs_path"))
        .or_else(|| v.get("file"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())?;
    let mut out = file.trim().to_owned();
    if let Some(line) = v
        .get("lineno")
        .or_else(|| v.get("line"))
        .and_then(Value::as_u64)
    {
        out.push(':');
        out.push_str(&line.to_string());
    }
    if let Some(func) = v
        .get("function")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        out.push_str(" in ");
        out.push_str(func.trim());
    }
    Some(out.chars().take(200).collect())
}

pub fn extract_call_stack_from_value(data: &Value) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(v) = data.get("call_stack") {
        push_call_stack_value(v, &mut out);
    }
    if out.is_empty()
        && let Some(v) = data.get("code.stacktrace")
    {
        push_call_stack_value(v, &mut out);
    }
    if out.is_empty()
        && let Some(v) = data.get("stacktrace")
    {
        push_call_stack_value(v, &mut out);
    }
    if out.is_empty() {
        let file = data
            .get("code.filepath")
            .or_else(|| data.get("filepath"))
            .and_then(|v| v.get("value").unwrap_or(v).as_str())
            .filter(|s| !s.trim().is_empty());
        if let Some(file) = file {
            let mut single = file.trim().to_owned();
            if let Some(line) = data
                .get("code.lineno")
                .or_else(|| data.get("lineno"))
                .and_then(|v| v.get("value").unwrap_or(v).as_u64())
            {
                single.push(':');
                single.push_str(&line.to_string());
            }
            if let Some(func) = data
                .get("code.function")
                .or_else(|| data.get("function"))
                .and_then(|v| v.get("value").unwrap_or(v).as_str())
                .filter(|s| !s.trim().is_empty())
            {
                single.push_str(" in ");
                single.push_str(func.trim());
            }
            out.push(single.chars().take(200).collect());
        }
    }
    out
}

fn extract_span_call_stack(data: &RawSpanData) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(raw) = &data.call_stack {
        push_call_stack_value(raw, &mut out);
    }
    if out.is_empty()
        && let Some(st) = &data.code_stacktrace
    {
        for line in st.lines().take(16) {
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.chars().take(200).collect());
            }
        }
    }
    if out.is_empty()
        && let Some(st) = &data.stacktrace
    {
        push_call_stack_value(st, &mut out);
    }
    if out.is_empty()
        && let Some(src) = extract_source_location(data)
    {
        out.push(src);
    }
    out
}

fn normalize_hex_id(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_hexdigit())
        .collect::<String>()
        .to_ascii_lowercase()
}

struct SqlAccum {
    sample_sql: String,
    source_location: Option<String>,
    call_stack: Vec<String>,
    exec_count: u64,
    sum_duration_us: u64,
}

/// Normalize SQL queries cleanly by stripping comments, replacing string/number
/// literals and `$1` binds with `?`, collapsing whitespace, and folding `IN (?, ...)`.
pub fn normalize_sql(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len().min(MAX_SQL_LEN));
    let mut i = 0usize;
    let mut last_space = true;

    let push_space = |out: &mut String, last_space: &mut bool| {
        if !*last_space {
            out.push(' ');
            *last_space = true;
        }
    };

    while i < bytes.len() {
        let b = bytes[i];
        // Strip /* ... */ block comments (e.g., Rails QueryLogs).
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            push_space(&mut out, &mut last_space);
            continue;
        }
        // Strip -- ... line comments.
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            push_space(&mut out, &mut last_space);
            continue;
        }
        // Collapse whitespace.
        if b.is_ascii_whitespace() {
            push_space(&mut out, &mut last_space);
            i += 1;
            continue;
        }
        // Preserve double-quoted or backtick identifiers intact.
        if b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            if let Ok(s) = std::str::from_utf8(&bytes[start..i]) {
                out.push_str(s);
                last_space = false;
            }
            continue;
        }
        // Replace single-quoted string literals with '?'.
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    i += 2;
                    continue;
                }
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push('?');
            last_space = false;
            continue;
        }
        // Positional parameters ($1, $2, ...) preceded by non-identifier char.
        if b == b'$'
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
            && (i == 0 || !is_ident_char(bytes[i - 1]))
        {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            out.push('?');
            last_space = false;
            continue;
        }
        // Numeric literals (including optional leading '-' after operator/space).
        let neg_num = b == b'-'
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
            && (i == 0
                || matches!(
                    bytes[i - 1],
                    b' ' | b'(' | b',' | b'=' | b'<' | b'>' | b'+' | b'-' | b'*' | b'/'
                ));
        if (b.is_ascii_digit() && (i == 0 || !is_ident_char(bytes[i - 1]))) || neg_num {
            if neg_num {
                i += 1;
            }
            if b == b'0' && i + 1 < bytes.len() && matches!(bytes[i + 1], b'x' | b'X') {
                i += 2;
                while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                    i += 1;
                }
            } else {
                while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
            }
            out.push('?');
            last_space = false;
            continue;
        }
        // Copy UTF-8 char verbatim.
        let ch_len = utf8_char_len(b);
        let end = (i + ch_len).min(bytes.len());
        if let Ok(s) = std::str::from_utf8(&bytes[i..end]) {
            out.push_str(s);
            last_space = false;
        } else {
            out.push('\u{FFFD}');
            last_space = false;
        }
        i = end;
    }

    let trimmed = out.trim();
    let folded = fold_in_lists(trimmed);
    if folded.len() <= MAX_SQL_LEN {
        folded
    } else {
        let mut end = MAX_SQL_LEN;
        while !folded.is_char_boundary(end) {
            end -= 1;
        }
        folded[..end].to_owned()
    }
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn utf8_char_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first & 0xE0 == 0xC0 {
        2
    } else if first & 0xF0 == 0xE0 {
        3
    } else {
        4
    }
}

fn fold_in_lists(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if i + 4 <= bytes.len()
            && bytes[i..i + 2].eq_ignore_ascii_case(b"IN")
            && (i == 0 || !is_ident_char(bytes[i - 1]))
        {
            let mut j = i + 2;
            while j < bytes.len() && bytes[j] == b' ' {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'(' {
                let mut k = j + 1;
                let mut only_q_and_commas = false;
                while k < bytes.len() && bytes[k] != b')' {
                    if bytes[k] == b'?' {
                        only_q_and_commas = true;
                        k += 1;
                    } else if matches!(bytes[k], b',' | b' ') {
                        k += 1;
                    } else {
                        only_q_and_commas = false;
                        break;
                    }
                }
                if only_q_and_commas && k < bytes.len() && bytes[k] == b')' {
                    out.push_str(&sql[i..i + 2]);
                    out.push_str(" (?)");
                    i = k + 1;
                    continue;
                }
            }
        }
        let ch_len = utf8_char_len(bytes[i]);
        let end = (i + ch_len).min(bytes.len());
        out.push_str(&sql[i..end]);
        i = end;
    }
    out
}

pub fn sql_fingerprint(normalized: &str) -> String {
    let hex = blake3::hash(normalized.as_bytes()).to_hex();
    hex.as_str()[..16].to_owned()
}

/// Split an optional inline `<oxiscope-segment>` or legacy `<sk-segment>` suffix.
pub fn split_sk_segment(raw_name: &str) -> (String, Option<String>) {
    dialect::split_inline_segment(raw_name)
}

pub fn normalize_graphql_op_candidate(raw: &str) -> Option<String> {
    let mut s = raw.trim();
    for prefix in [
        "graphql.execute_query:",
        "execute_query.graphql:",
        "graphql.query:",
        "graphql.mutation:",
        "graphql.subscription:",
        "query ",
        "mutation ",
        "subscription ",
    ] {
        if let Some(rest) = s.strip_prefix(prefix) {
            s = rest.trim_start();
            break;
        }
    }
    let token_end = s
        .find(|c: char| c.is_whitespace() || matches!(c, '(' | '{' | '@'))
        .unwrap_or(s.len());
    let tok = s[..token_end].trim();
    if tok.is_empty()
        || matches!(
            tok.to_ascii_lowercase().as_str(),
            "anonymous" | "<anonymous>" | "[anonymous]"
        )
    {
        return Some("[anonymous]".to_owned());
    }
    if tok
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-'))
    {
        return Some(tok.chars().take(120).collect());
    }
    None
}

pub fn parse_graphql_document_operation(doc: &str) -> Option<String> {
    let mut rest = doc.trim_start();
    while rest.starts_with('#') {
        let nl = rest.find('\n')?;
        rest = rest[nl + 1..].trim_start();
    }
    if rest.is_empty() {
        return None;
    }
    if rest.starts_with('{') {
        return Some("[anonymous]".to_owned());
    }
    for kw in ["query", "mutation", "subscription"] {
        if let Some(after) = rest.strip_prefix(kw) {
            let next = after.chars().next()?;
            if next == '{' || next == '(' || next == '@' {
                return Some("[anonymous]".to_owned());
            }
            if next.is_whitespace() {
                let after_ws = after.trim_start();
                if after_ws.starts_with('{') || after_ws.starts_with('(') {
                    return Some("[anonymous]".to_owned());
                }
                return normalize_graphql_op_candidate(after_ws);
            }
        }
    }
    None
}

pub fn promote_graphql_transaction_name<'a>(
    base_name: &str,
    root_op: &str,
    explicit_op_name: Option<&str>,
    explicit_doc: Option<&str>,
    spans: impl Iterator<Item = (&'a str, Option<&'a str>, Option<&'a str>, Option<&'a str>)>,
) -> String {
    if base_name.starts_with("graphql:") {
        return base_name.to_owned();
    }
    let mut resolved = explicit_op_name.and_then(normalize_graphql_op_candidate);
    let mut doc_candidate = explicit_doc.and_then(parse_graphql_document_operation);
    let mut saw_gql_span = false;

    for (span_op, span_desc, span_gql_name, span_gql_doc) in spans {
        if span_op.starts_with("graphql") || span_op.contains("graphql") {
            saw_gql_span = true;
        }
        if resolved.is_none()
            && let Some(n) = span_gql_name.and_then(normalize_graphql_op_candidate)
        {
            resolved = Some(n);
        }
        if resolved.is_none()
            && matches!(
                span_op,
                "graphql.execute_query"
                    | "execute_query.graphql"
                    | "graphql.query"
                    | "graphql.mutation"
                    | "graphql.subscription"
                    | "graphql.operation"
            )
            && let Some(desc) = span_desc
            && let Some(n) = normalize_graphql_op_candidate(desc)
        {
            resolved = Some(n);
        }
        if doc_candidate.is_none()
            && let Some(doc) = span_gql_doc.and_then(parse_graphql_document_operation)
        {
            doc_candidate = Some(doc);
        }
    }

    let op_name = resolved.or(doc_candidate);
    let lower_base = base_name.to_ascii_lowercase();
    let is_gql_tx = base_name == "<unlabeled>"
        || lower_base.contains("graphql")
        || root_op.starts_with("graphql")
        || saw_gql_span;
    if is_gql_tx {
        if let Some(name) = op_name {
            return format!("graphql:{name}");
        }
        if saw_gql_span {
            return "graphql:[anonymous]".to_owned();
        }
    }
    base_name.to_owned()
}

pub fn infer_segment(
    explicit_seg: Option<&str>,
    is_error: bool,
    tx_name: &str,
    op: &str,
    content_type: Option<&str>,
    view_us: u64,
) -> String {
    if let Some(seg) = explicit_seg.and_then(dialect::sanitize_segment) {
        return seg;
    }
    if is_error {
        return "error".to_owned();
    }
    if tx_name.starts_with("graphql:") {
        return "json".to_owned();
    }
    if let Some(ct) = content_type {
        let low = ct.to_ascii_lowercase();
        if low.contains("json") {
            return "json".to_owned();
        }
        if low.contains("html") {
            return "html".to_owned();
        }
        if low.contains("xml") {
            return "xml".to_owned();
        }
        if low.contains("text/plain") {
            return "text".to_owned();
        }
    }
    if view_us > 0 && (op.starts_with("http") || op == "default") {
        return "html".to_owned();
    }
    if dialect::is_job_op(op) {
        return "job".to_owned();
    }
    if op == "pageload" || op == "navigation" || op.starts_with("ui.") || op.starts_with("browser.")
    {
        return "browser".to_owned();
    }
    if op.starts_with("rpc.") {
        return "rpc".to_owned();
    }
    if dialect::is_api_tx_hint(tx_name) {
        return "json".to_owned();
    }
    "ok".to_owned()
}

fn extract_content_type_from_headers(headers: &Value) -> Option<&str> {
    if let Some(map) = headers.as_object() {
        for (k, v) in map {
            if k.eq_ignore_ascii_case("content-type")
                && let Some(s) = v.as_str()
            {
                return Some(s);
            }
        }
    }
    None
}

fn merge_intervals(mut intervals: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    if intervals.is_empty() {
        return intervals;
    }
    intervals.sort_unstable();
    let mut merged = Vec::with_capacity(intervals.len());
    let mut cur = intervals[0];
    for (s, e) in intervals.into_iter().skip(1) {
        if s <= cur.1 {
            cur.1 = cur.1.max(e);
        } else {
            merged.push(cur);
            cur = (s, e);
        }
    }
    merged.push(cur);
    merged
}

fn union_intervals(mut a: Vec<(u64, u64)>, b: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    a.extend(b);
    merge_intervals(a)
}

fn subtract_intervals(targets: &[(u64, u64)], occupied: &[(u64, u64)]) -> Vec<(u64, u64)> {
    if targets.is_empty() || occupied.is_empty() {
        return targets.to_vec();
    }
    let mut out = Vec::with_capacity(targets.len());
    let mut occ_idx = 0usize;
    for &(mut s, e) in targets {
        while occ_idx < occupied.len() && occupied[occ_idx].1 <= s {
            occ_idx += 1;
        }
        let mut j = occ_idx;
        while j < occupied.len() && occupied[j].0 < e {
            let (os, oe) = occupied[j];
            if os > s {
                out.push((s, os.min(e)));
            }
            s = s.max(oe);
            if s >= e {
                break;
            }
            j += 1;
        }
        if s < e {
            out.push((s, e));
        }
    }
    out
}

fn intervals_len(intervals: &[(u64, u64)]) -> u64 {
    intervals.iter().map(|(s, e)| e - s).sum()
}

#[derive(Clone, Copy, Debug)]
pub struct EpochMicros(pub i64);

impl<'de> Deserialize<'de> for EpochMicros {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = EpochMicros;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("unix epoch seconds or RFC3339 timestamp")
            }
            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(EpochMicros((v * 1_000_000.0).round() as i64))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(EpochMicros(v.saturating_mul(1_000_000)))
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(EpochMicros((v as i64).saturating_mul(1_000_000)))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(v) {
                    return Ok(EpochMicros(dt.timestamp_micros()));
                }
                if let Ok(secs) = v.parse::<f64>() {
                    return Ok(EpochMicros((secs * 1_000_000.0).round() as i64));
                }
                Err(E::custom("invalid timestamp"))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Deserialize)]
struct RawTransaction {
    event_id: Option<String>,
    transaction: Option<String>,
    transaction_info: Option<RawTransactionInfo>,
    request: Option<RawRequest>,
    environment: Option<String>,
    release: Option<String>,
    platform: Option<String>,
    start_timestamp: Option<EpochMicros>,
    timestamp: Option<EpochMicros>,
    contexts: Option<RawContexts>,
    #[serde(default)]
    tags: HashMap<String, Value>,
    #[serde(default)]
    spans: Vec<RawSpan>,
    measurements: Option<HashMap<String, RawMeasurement>>,
}

#[derive(Deserialize)]
struct RawTransactionInfo {
    source: Option<String>,
}

#[derive(Deserialize)]
struct RawRequest {
    method: Option<String>,
    url: Option<String>,
    route: Option<String>,
}

#[derive(Deserialize)]
struct RawContexts {
    trace: Option<RawTraceContext>,
    response: Option<RawResponseContext>,
    graphql: Option<RawGraphqlContext>,
}

#[derive(Deserialize)]
struct RawGraphqlContext {
    operation_name: Option<String>,
    document: Option<String>,
}

#[derive(Deserialize)]
struct RawTraceContext {
    trace_id: Option<String>,
    op: Option<String>,
    status: Option<String>,
    data: Option<serde_json::Map<String, Value>>,
}

#[derive(Deserialize)]
struct RawResponseContext {
    status_code: Option<u16>,
    headers: Option<Value>,
}

#[derive(Deserialize)]
struct RawMeasurement {
    value: Option<f64>,
}

#[derive(Deserialize)]
struct RawSpan {
    op: Option<String>,
    description: Option<String>,
    start_timestamp: Option<EpochMicros>,
    timestamp: Option<EpochMicros>,
    data: Option<RawSpanData>,
}

#[derive(Deserialize)]
struct RawSpanData {
    cached: Option<bool>,
    filepath: Option<String>,
    lineno: Option<u64>,
    function: Option<String>,
    #[serde(rename = "code.filepath")]
    code_filepath: Option<String>,
    #[serde(rename = "code.lineno")]
    code_lineno: Option<u64>,
    #[serde(rename = "code.function")]
    code_function: Option<String>,
    #[serde(rename = "code.stacktrace")]
    code_stacktrace: Option<String>,
    call_stack: Option<Value>,
    stacktrace: Option<Value>,
    #[serde(rename = "db.query.text")]
    db_query_text: Option<String>,
    #[serde(rename = "db.statement")]
    db_statement: Option<String>,
    #[serde(rename = "db.system")]
    db_system: Option<String>,
    #[serde(rename = "db.system.name")]
    db_system_name: Option<String>,
    source: Option<String>,
    #[serde(rename = "oxiscope.allocations")]
    oxiscope_allocations: Option<Value>,
    #[serde(rename = "code.allocations")]
    code_allocations: Option<Value>,
    #[serde(rename = "process.runtime.gc.allocations")]
    gc_allocations: Option<Value>,
    #[serde(rename = "memory.allocated_objects")]
    memory_allocated_objects: Option<Value>,
    #[serde(rename = "ruby.allocations")]
    legacy_ruby_allocations: Option<Value>,
    #[serde(rename = "oxiscope.category")]
    oxiscope_category: Option<String>,
    #[serde(rename = "graphql.operation.name")]
    graphql_operation_name: Option<String>,
    #[serde(rename = "graphql.document")]
    graphql_document: Option<String>,
    #[serde(rename = "http.response.content_type")]
    http_response_content_type: Option<String>,
    format: Option<Value>,
}

impl RawSpanData {
    fn allocations(&self) -> u64 {
        [
            self.oxiscope_allocations.as_ref(),
            self.code_allocations.as_ref(),
            self.gc_allocations.as_ref(),
            self.memory_allocated_objects.as_ref(),
            self.legacy_ruby_allocations.as_ref(),
        ]
        .into_iter()
        .flatten()
        .find_map(dialect::value_as_u64)
        .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_normalization_strips_comments_and_preserves_identifiers() {
        let raw = r#"/*application:Shop,controller:orders*/ SELECT "products".* FROM "products" WHERE "products"."id" IN (1, 2, 3) AND "name" = 'foo''bar' AND v2_tier = $1 -- tail"#;
        let norm = normalize_sql(raw);
        assert_eq!(
            norm,
            r#"SELECT "products".* FROM "products" WHERE "products"."id" IN (?) AND "name" = ? AND v2_tier = ?"#
        );
        assert_eq!(sql_fingerprint(&norm).len(), 16);
    }

    #[test]
    fn histogram_records_merges_and_computes_quantiles() {
        let mut a = LatencyHistogram::default();
        for us in [50, 200, 1_500, 12_000, 45_000, 500_000, 12_000_000] {
            a.record_us(us);
        }
        let bytes = a.to_bytes();
        let mut b = LatencyHistogram::from_bytes(&bytes).unwrap();
        b.merge(&a);
        assert_eq!(b.total_count(), 14);
        assert!(b.quantile_ms(0.5) > 1.0 && b.quantile_ms(0.5) < 50.0);
        assert!(b.quantile_ms(0.99) >= b.quantile_ms(0.95));
        assert!(LatencyHistogram::from_bytes(&[0u8; 10]).is_none());
        assert!(!b.distribution().is_empty());
    }

    #[test]
    fn extracts_rails_transaction_breakdown_and_n_plus_one() {
        let mut spans = vec![json!({
            "op": "template.render",
            "description": "orders/show.html.erb",
            "start_timestamp": 1764974880.010,
            "timestamp": 1764974880.110,
        })];
        for i in 0..6 {
            let s = 1764974880.020 + (i as f64) * 0.010;
            spans.push(json!({
                "op": "db.sql.active_record",
                "description": format!("SELECT \"products\".* FROM \"products\" WHERE \"products\".\"id\" = {}", i + 1),
                "start_timestamp": s,
                "timestamp": s + 0.005,
                "data": {"cached": false, "filepath": "app/controllers/orders_controller.rb", "lineno": 14}
            }));
        }
        spans.push(json!({
            "op": "cache.read",
            "description": "rates:usd",
            "start_timestamp": 1764974880.115,
            "timestamp": 1764974880.120,
        }));
        spans.push(json!({
            "op": "http.client",
            "description": "POST https://pay.example.test/charge",
            "start_timestamp": 1764974880.125,
            "timestamp": 1764974880.145,
        }));
        let tx = json!({
            "event_id": "a73646571773420fa4932148737b6781",
            "type": "transaction",
            "platform": "ruby",
            "transaction": "OrdersController#show",
            "environment": "production",
            "release": "shop@1.2.3",
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.200,
            "contexts": {
                "trace": {"trace_id": "81387d89ab124b88934123481237abcd", "op": "http.server", "status": "ok"}
            },
            "measurements": {"ruby_allocations": {"value": 4200.0}},
            "spans": spans
        });
        let extracted = extract_transaction(tx.to_string().as_bytes(), &json!({})).unwrap();
        assert_eq!(extracted.transaction_name, "OrdersController#show");
        assert_eq!(extracted.platform, "ruby");
        assert_eq!(extracted.duration_us, 200_000);
        assert_eq!(extracted.db_us, 30_000);
        // View wrapped 6 * 5ms = 30ms of DB inside its 100ms window -> exclusive view = 70ms!
        assert_eq!(extracted.view_us, 70_000);
        assert_eq!(extracted.cache_us, 5_000);
        assert_eq!(extracted.http_us, 20_000);
        assert_eq!(extracted.app_us, 75_000);
        assert_eq!(
            extracted.db_us
                + extracted.view_us
                + extracted.cache_us
                + extracted.http_us
                + extracted.app_us,
            extracted.duration_us
        );
        assert!(extracted.has_n_plus_one);
        assert_eq!(extracted.sql_groups.len(), 1);
        assert_eq!(extracted.sql_groups[0].exec_count, 6);
        assert_eq!(
            extracted.sql_groups[0].source_location.as_deref(),
            Some("app/controllers/orders_controller.rb:14")
        );
        assert_eq!(extracted.allocations, 4200);
    }

    #[test]
    fn rfc3339_timestamps_sessions_check_ins_and_apdex() {
        let tx = json!({
            "transaction": "HealthController#show",
            "platform": "node",
            "start_timestamp": "2026-12-05T16:50:00.000Z",
            "timestamp": "2026-12-05T16:50:00.050Z",
            "spans": [
                {"op": "db.sql.active_record", "description": "SELECT 1", "data": {"cached": true}},
                {"op": "db.sql.active_record", "description": "BEGIN"},
                {"op": "rsc.render", "description": "HomePage", "start_timestamp": "2026-12-05T16:50:00.010Z", "timestamp": "2026-12-05T16:50:00.025Z"}
            ]
        });
        let extracted = extract_transaction(tx.to_string().as_bytes(), &json!({})).unwrap();
        assert_eq!(extracted.platform, "node");
        assert_eq!(extracted.duration_us, 50_000);
        assert_eq!(extracted.view_us, 15_000);
        assert!(!extracted.has_n_plus_one);
        assert!(extracted.sql_groups.is_empty());

        let cr = extract_client_report(
            br#"{"timestamp":"2026-12-05T16:50:00Z","discarded_events":[{"reason":"network_error","category":"transaction","quantity":2}]}"#,
        )
        .unwrap();
        assert!(cr.timestamp.is_some());
        assert_eq!(cr.discarded_events[0].quantity, 2);

        let sess = extract_session(
            br#"{"init":true,"status":"crashed","errors":1,"started":"2026-12-05T16:50:00Z","attrs":{"release":"web@2.0.0","environment":"production"}}"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(sess.release, "web@2.0.0");
        assert_eq!((sess.total, sess.errored, sess.crashed), (1, 1, 1));

        let aggs = extract_sessions(
            br#"{"attrs":{"release":"api@1.0.0","environment":"staging"},"aggregates":[{"started":"2026-12-05T16:50:00Z","exited":18,"errored":1,"crashed":1}]}"#,
        )
        .unwrap();
        assert_eq!(aggs[0].total, 20);
        assert_eq!(aggs[0].crashed, 1);

        let ci = extract_check_in(
            br#"{"monitor_slug":"nightly-sync","status":"ok","duration":1.25,"environment":"production","monitor_config":{"schedule":{"type":"crontab","value":"0 2 * * *"}}}"#,
        )
        .unwrap();
        assert_eq!(ci.monitor_slug, "nightly-sync");
        assert_eq!(ci.duration_ms, Some(1250.0));
        assert_eq!(ci.schedule_value.as_deref(), Some("0 2 * * *"));

        let mut hist = LatencyHistogram::default();
        hist.record_us(100_000); // satisfied (<300ms)
        hist.record_us(600_000); // tolerating (300ms..1200ms)
        hist.record_us(2_000_000); // miserable (>1200ms)
        assert!(hist.apdex(300_000) > 0.4 && hist.apdex(300_000) < 0.6);
        assert!(hist.user_misery(1_200_000) > 0.05);
    }

    #[test]
    fn extracts_sentry_v11_span_streaming_v2_segments_and_n_plus_one() {
        let mut items = vec![json!({
            "name": "GET /api/orders",
            "span_id": "9ae145610f5a6948",
            "trace_id": "fc9818a3c02c48529a6637071b6268d2",
            "start_timestamp": 1796519186.000,
            "end_timestamp": 1796519186.100,
            "is_segment": true,
            "status": "ok",
            "attributes": {
                "sentry.op": {"value": "http.server", "type": "string"},
                "sentry.segment.name": {"value": "GET /api/orders", "type": "string"},
                "sentry.segment.id": {"value": "9ae145610f5a6948", "type": "string"},
                "sentry.sdk.name": {"value": "sentry.javascript.node", "type": "string"},
                "sentry.release": {"value": "nextjs-web@1.0.0", "type": "string"},
                "sentry.environment": {"value": "production", "type": "string"},
                "oxiscope.allocations": {"value": 1500, "type": "integer"}
            }
        })];
        for i in 0..6 {
            items.push(json!({
                "name": format!("SELECT \"products\".* FROM \"products\" WHERE \"id\" = {i}"),
                "span_id": format!("8e43afcbd1943e5{i}"),
                "trace_id": "fc9818a3c02c48529a6637071b6268d2",
                "parent_span_id": "9ae145610f5a6948",
                "start_timestamp": 1796519186.010 + (i as f64) * 0.010,
                "end_timestamp": 1796519186.015 + (i as f64) * 0.010,
                "is_segment": false,
                "status": "ok",
                "attributes": {
                    "sentry.op": {"value": "db.prisma", "type": "string"},
                    "db.system": {"value": "postgresql", "type": "string"},
                    "code.filepath": {"value": "app/api/orders/route.ts", "type": "string"},
                    "code.lineno": {"value": 16, "type": "integer"},
                    "sentry.segment.name": {"value": "GET /api/orders", "type": "string"},
                    "sentry.segment.id": {"value": "9ae145610f5a6948", "type": "string"}
                }
            }));
        }
        let payload = json!({ "version": 2, "items": items }).to_string();
        let header = json!({ "sdk": { "name": "sentry.javascript.node" } });
        let txs = extract_span_v2_transactions(payload.as_bytes(), &header).unwrap();
        assert_eq!(txs.len(), 1);
        let tx = &txs[0];
        assert_eq!(tx.transaction_name, "GET /api/orders");
        assert_eq!(tx.platform, "node");
        assert_eq!(tx.op, "http.server");
        assert_eq!(tx.release_name.as_deref(), Some("nextjs-web@1.0.0"));
        assert!(tx.has_n_plus_one);
        assert_eq!(tx.db_us, 30_000);
        assert_eq!(tx.app_us, 70_000);
        assert_eq!(tx.allocations, 1500);
        assert_eq!(
            tx.sql_groups[0].source_location.as_deref(),
            Some("app/api/orders/route.ts:16")
        );

        let browser_single = json!({
            "name": "/checkout",
            "span_id": "1111222233334444",
            "trace_id": "aaaabbbbccccddddeeeeffff11112222",
            "start_timestamp": 1796519186.0,
            "end_timestamp": 1796519186.050,
            "is_segment": true,
            "attributes": {
                "sentry.op": {"value": "pageload", "type": "string"},
                "sentry.sdk.name": {"value": "sentry.javascript.browser", "type": "string"}
            }
        })
        .to_string();
        let b_txs = extract_span_v2_transactions(browser_single.as_bytes(), &json!({})).unwrap();
        assert_eq!(b_txs[0].platform, "javascript");
        assert_eq!(b_txs[0].op, "pageload");
    }

    #[test]
    fn extracts_multi_frame_call_stack_from_sql_spans() {
        let tx = json!({
            "event_id": "a73646571773420fa4932148737b6789",
            "type": "transaction",
            "platform": "ruby",
            "transaction": "OrdersController#show",
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.050,
            "spans": [
                {
                    "op": "db.sql.active_record",
                    "description": "SELECT \"products\".* FROM \"products\" WHERE \"id\" = 1",
                    "start_timestamp": 1764974880.010,
                    "timestamp": 1764974880.020,
                    "data": {
                        "code.stacktrace": "app/services/catalog_pricing_service.rb:12 in line_item_payload\napp/presenters/order_summary_presenter.rb:14 in present\napp.rb:166 in show"
                    }
                }
            ]
        });
        let extracted = extract_transaction(tx.to_string().as_bytes(), &json!({})).unwrap();
        assert_eq!(extracted.sql_groups.len(), 1);
        assert_eq!(
            extracted.sql_groups[0].call_stack,
            vec![
                "app/services/catalog_pricing_service.rb:12 in line_item_payload",
                "app/presenters/order_summary_presenter.rb:14 in present",
                "app.rb:166 in show",
            ]
        );
        assert_eq!(
            extracted.sql_groups[0].source_location.as_deref(),
            Some("app/services/catalog_pricing_service.rb:12 in line_item_payload")
        );
    }

    #[test]
    fn promotes_graphql_operations_and_infers_segments() {
        let tx = json!({
            "event_id": "c73646571773420fa4932148737b6799",
            "type": "transaction",
            "platform": "ruby",
            "transaction": "School::GraphqlController#execute",
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.060,
            "contexts": { "trace": { "op": "http.server", "status": "ok" } },
            "spans": [
                {
                    "op": "graphql.execute_query",
                    "description": "graphql.execute_query: CreateCheckout",
                    "start_timestamp": 1764974880.010,
                    "timestamp": 1764974880.055
                }
            ]
        });
        let ext = extract_transaction(tx.to_string().as_bytes(), &json!({})).unwrap();
        assert_eq!(ext.transaction_name, "graphql:CreateCheckout");
        assert_eq!(ext.segment, "json");
        let stored: Value = serde_json::from_slice(&ext.raw_payload).unwrap();
        assert_eq!(stored["transaction"], "graphql:CreateCheckout");

        let anon_tx = json!({
            "event_id": "d73646571773420fa4932148737b6799",
            "type": "transaction",
            "platform": "ruby",
            "transaction": "POST /graphql",
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.030,
            "contexts": { "trace": { "op": "http.server", "status": "ok" } },
            "spans": [
                {
                    "op": "graphql.parse",
                    "description": "graphql.parse",
                    "data": { "graphql.document": "{ viewer { id } }" },
                    "start_timestamp": 1764974880.005,
                    "timestamp": 1764974880.010
                }
            ]
        });
        let anon_ext = extract_transaction(anon_tx.to_string().as_bytes(), &json!({})).unwrap();
        assert_eq!(anon_ext.transaction_name, "graphql:[anonymous]");
        assert_eq!(anon_ext.segment, "json");

        let err_tx = json!({
            "event_id": "e73646571773420fa4932148737b6799",
            "type": "transaction",
            "platform": "ruby",
            "transaction": "CheckoutsController#create",
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.020,
            "contexts": { "trace": { "op": "http.server", "status": "internal_error" }, "response": { "status_code": 500 } }
        });
        let err_ext = extract_transaction(err_tx.to_string().as_bytes(), &json!({})).unwrap();
        assert_eq!(err_ext.segment, "error");

        let (base, seg) = split_sk_segment("OrdersController#show<sk-segment>html</sk-segment>");
        assert_eq!(base, "OrdersController#show");
        assert_eq!(seg.as_deref(), Some("html"));

        let canonical_tx = json!({
            "event_id": "f73646571773420fa4932148737b6799",
            "type": "transaction",
            "platform": "node",
            "transaction": "OrdersController#show<oxiscope-segment>json</oxiscope-segment>",
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.040,
            "measurements": { "oxiscope.allocations": { "value": 812.0 } },
            "contexts": { "trace": { "op": "http.server", "status": "ok" } }
        });
        let can_ext = extract_transaction(canonical_tx.to_string().as_bytes(), &json!({})).unwrap();
        assert_eq!(can_ext.transaction_name, "OrdersController#show");
        assert_eq!(can_ext.segment, "json");
        assert_eq!(can_ext.allocations, 812);
    }

    #[test]
    fn weighted_histograms_sample_rate_and_endpoint_naming() {
        let mut h = LatencyHistogram::default();
        h.record_us_weighted(10_000, 1);
        h.record_us_weighted(200_000, 20);
        assert_eq!(h.total_count(), 21);
        assert!(h.quantile_ms(0.50) > 150.0);

        assert_eq!(
            normalize_url_path_template(
                "https://shop.test/api/v2/orders/42/items/550e8400-e29b-41d4-a716-446655440000?foo=1"
            ),
            Some("/api/v2/orders/:id/items/:id".to_owned())
        );

        let tx_json = json!({
            "event_id": "a73646571773420fa4932148737b6791",
            "type": "transaction",
            "platform": "ruby",
            "transaction": "OrdersController#show",
            "request": { "method": "GET", "url": "https://shop.test/orders/987" },
            "start_timestamp": 1764974880.000,
            "timestamp": 1764974880.025,
            "contexts": { "trace": { "op": "http.server", "status": "ok" } }
        });
        let header = json!({ "trace": { "sample_rate": "0.05" } });
        let mut ext = extract_transaction(tx_json.to_string().as_bytes(), &header).unwrap();
        assert!((ext.sample_rate - 0.05).abs() < 1e-6);
        assert!((ext.sample_weight - 20.0).abs() < 1e-4);
        assert_eq!(ext.handler_name.as_deref(), Some("OrdersController#show"));
        assert_eq!(ext.route_name.as_deref(), Some("GET /orders/:id"));
        assert_eq!(ext.transaction_name, "OrdersController#show");

        ext.apply_endpoint_naming(EndpointNaming::Route);
        assert_eq!(ext.transaction_name, "GET /orders/:id");
        ext.apply_endpoint_naming(EndpointNaming::Handler);
        assert_eq!(ext.transaction_name, "OrdersController#show");

        let invalid_header = json!({ "trace": { "sample_rate": -0.5 } });
        let fallback =
            extract_transaction(tx_json.to_string().as_bytes(), &invalid_header).unwrap();
        assert_eq!(fallback.sample_rate, 1.0);
        assert_eq!(fallback.sample_weight, 1.0);
    }
}
