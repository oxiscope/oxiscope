//! Structured log normalization, pattern clustering template generation,
//! Sentry Structured Logs decoding, and CLI/stdin log line parsing.

use crate::DecodeError;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

pub const MAX_LOG_BODY_LEN: usize = 16 * 1024;
pub const MAX_LOGS_PER_BATCH: usize = 4096;
pub const MAX_PATTERN_TEMPLATE_LEN: usize = 512;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ExtractedLog {
    pub id: String,
    pub timestamp_ms: i64,
    pub level: String,
    pub severity_number: i32,
    pub service_name: String,
    pub environment: String,
    pub release_name: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub pattern_fingerprint: String,
    pub pattern_template: String,
    pub body: String,
    pub attributes: Value,
}

#[derive(Clone, Debug)]
pub struct CliLogDefaults {
    pub service_name: String,
    pub environment: String,
    pub release_name: Option<String>,
    pub default_level: String,
    pub trace_id: Option<String>,
}

impl Default for CliLogDefaults {
    fn default() -> Self {
        Self {
            service_name: "app".to_owned(),
            environment: "production".to_owned(),
            release_name: None,
            default_level: "info".to_owned(),
            trace_id: None,
        }
    }
}

pub fn normalize_level_and_severity(
    level: Option<&str>,
    severity_number: Option<i32>,
) -> (String, i32) {
    if let Some(raw) = level.map(str::trim).filter(|s| !s.is_empty()) {
        let lower = raw.to_ascii_lowercase();
        let norm = match lower.as_str() {
            "trace" | "trc" => ("trace", 1),
            "debug" | "dbg" => ("debug", 5),
            "info" | "information" | "inf" => ("info", 9),
            "warn" | "warning" | "wrn" => ("warn", 13),
            "error" | "err" | "severe" => ("error", 17),
            "fatal" | "critical" | "crit" | "panic" | "emerg" | "alert" => ("fatal", 21),
            _ => {
                if let Ok(n) = lower.parse::<i32>() {
                    return severity_from_number(n);
                }
                return ("info".to_owned(), severity_number.unwrap_or(9).clamp(1, 24));
            }
        };
        let sev = severity_number
            .filter(|n| (1..=24).contains(n))
            .unwrap_or(norm.1);
        return (norm.0.to_owned(), sev);
    }
    if let Some(n) = severity_number.filter(|n| *n > 0) {
        return severity_from_number(n);
    }
    ("info".to_owned(), 9)
}

fn severity_from_number(n: i32) -> (String, i32) {
    // Support both OTel (1..=24) and Pino/Bunyan numeric levels (10..=60).
    let otel = match n {
        10 => 1,
        20 => 5,
        30 => 9,
        40 => 13,
        50 => 17,
        60 => 21,
        other => other.clamp(1, 24),
    };
    let level = match otel {
        1..=4 => "trace",
        5..=8 => "debug",
        9..=12 => "info",
        13..=16 => "warn",
        17..=20 => "error",
        _ => "fatal",
    };
    (level.to_owned(), otel)
}

pub fn normalize_hex_id(raw: &str, min_len: usize, max_len: usize) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_hexdigit())
        .collect::<String>()
        .to_ascii_lowercase();
    if cleaned.len() >= min_len && cleaned.len() <= max_len && cleaned.bytes().any(|b| b != b'0') {
        Some(cleaned)
    } else {
        None
    }
}

pub fn parse_flexible_timestamp_ms(val: &Value) -> Option<i64> {
    match val {
        Value::Number(n) => n.as_f64().map(epoch_f64_to_ms),
        Value::String(s) => parse_timestamp_str_ms(s),
        _ => None,
    }
}

pub fn parse_timestamp_str_ms(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.timestamp_millis());
    }
    if let Ok(num) = trimmed.parse::<f64>()
        && num.is_finite()
        && num > 0.0
    {
        return Some(epoch_f64_to_ms(num));
    }
    None
}

fn epoch_f64_to_ms(v: f64) -> i64 {
    if !v.is_finite() || v <= 0.0 {
        return 0;
    }
    if v >= 1e17 {
        (v / 1_000_000.0).round() as i64
    } else if v >= 1e14 {
        (v / 1_000.0).round() as i64
    } else if v >= 1e11 {
        v.round() as i64
    } else {
        (v * 1_000.0).round() as i64
    }
}

/// Mask variable literals (timestamps, URLs, UUIDs, hex IDs, IPs, quoted strings,
/// durations, and standalone numbers) into deterministic templates for pattern clustering.
pub fn normalize_log_template(body: &str) -> (String, String) {
    let masked_quotes = mask_quoted_and_whitespace(body);
    let toks: Vec<&str> = masked_quotes.split_whitespace().collect();
    let mut out = String::with_capacity(masked_quotes.len().min(MAX_PATTERN_TEMPLATE_LEN));
    let mut i = 0usize;
    while i < toks.len() {
        let norm = if i + 1 < toks.len() && is_ymd_date(toks[i]) && is_hms_time(toks[i + 1]) {
            if i + 2 < toks.len() && is_tz_token(toks[i + 2]) {
                i += 3;
            } else {
                i += 2;
            }
            "<TS>".to_owned()
        } else {
            let tok = toks[i];
            i += 1;
            normalize_token(tok)
        };
        if !out.is_empty() {
            out.push(' ');
        }
        if out.len() + norm.len() > MAX_PATTERN_TEMPLATE_LEN {
            let rem = MAX_PATTERN_TEMPLATE_LEN.saturating_sub(out.len());
            let clipped: String = norm.chars().take(rem).collect();
            out.push_str(&clipped);
            break;
        }
        out.push_str(&norm);
    }
    let template = if out.is_empty() {
        "<EMPTY>".to_owned()
    } else {
        out
    };
    let fp = blake3::hash(template.as_bytes()).to_hex()[..16].to_owned();
    (fp, template)
}

fn mask_quoted_and_whitespace(input: &str) -> String {
    let mut out = String::with_capacity(input.len().min(MAX_LOG_BODY_LEN));
    let bytes = input.as_bytes();
    let mut i = 0;
    let mut last_space = true;
    while i < bytes.len() && out.len() < MAX_PATTERN_TEMPLATE_LEN * 2 {
        let b = bytes[i];
        if b == b'\'' || b == b'"' {
            let quote = b;
            let mut j = i + 1;
            let mut closed = false;
            while j < bytes.len() {
                if bytes[j] == b'\\' && j + 1 < bytes.len() {
                    j += 2;
                    continue;
                }
                if bytes[j] == quote {
                    if quote == b'\'' && j + 1 < bytes.len() && bytes[j + 1] == b'\'' {
                        j += 2;
                        continue;
                    }
                    closed = true;
                    break;
                }
                j += 1;
            }
            if closed {
                out.push_str("'<STR>'");
                last_space = false;
                i = j + 1;
                continue;
            }
        }
        if b.is_ascii_whitespace() {
            if !last_space {
                out.push(' ');
                last_space = true;
            }
            i += 1;
        } else if let Some(ch) = input[i..].chars().next() {
            out.push(ch);
            last_space = false;
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

fn normalize_token(raw: &str) -> String {
    let (prefix, core, suffix) = split_surrounding_punct(raw);
    if core.is_empty() {
        return raw.to_owned();
    }

    let replaced = if let Some((k, v)) = core.split_once('=') {
        if !k.is_empty()
            && !k.contains('/')
            && !k.starts_with("http://")
            && !k.starts_with("https://")
        {
            let (vp, vc, vs) = split_surrounding_punct(v);
            format!("{k}={vp}{}{vs}", normalize_scalar_or_path(vc))
        } else {
            normalize_scalar_or_path(core)
        }
    } else {
        normalize_scalar_or_path(core)
    };

    format!("{prefix}{replaced}{suffix}")
}

fn split_surrounding_punct(s: &str) -> (&str, &str, &str) {
    let bytes = s.as_bytes();
    let mut end = bytes.len();
    while end > 0 && matches!(bytes[end - 1], b',' | b';' | b'.' | b')' | b']') {
        end -= 1;
    }
    let mut start = 0usize;
    if !s.starts_with("'<STR>'") {
        while start < end && matches!(bytes[start], b'(' | b'[') {
            start += 1;
        }
    }
    (&s[..start], &s[start..end], &s[end..])
}

fn is_ymd_date(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
}

fn is_hms_time(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 8
        || !b[0..2].iter().all(u8::is_ascii_digit)
        || b[2] != b':'
        || !b[3..5].iter().all(u8::is_ascii_digit)
        || b[5] != b':'
        || !b[6..8].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    let rest = &s[8..];
    if rest.is_empty() {
        return true;
    }
    let rest = if let Some(frac) = rest.strip_prefix('.') {
        let digits = frac.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return false;
        }
        &frac[digits..]
    } else {
        rest
    };
    rest.is_empty() || is_tz_token(rest)
}

fn is_tz_token(s: &str) -> bool {
    if matches!(s, "UTC" | "GMT" | "Z") {
        return true;
    }
    let b = s.as_bytes();
    if !b.first().is_some_and(|c| matches!(c, b'+' | b'-')) {
        return false;
    }
    (b.len() == 5 && b[1..5].iter().all(u8::is_ascii_digit))
        || (b.len() == 6
            && b[3] == b':'
            && b[1..3].iter().all(u8::is_ascii_digit)
            && b[4..6].iter().all(u8::is_ascii_digit))
}

fn normalize_scalar_or_path(tok: &str) -> String {
    let lower = tok.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return "<URL>".to_owned();
    }
    if is_iso_timestamp(tok) {
        return "<TS>".to_owned();
    }
    if is_uuid(tok) {
        return "<UUID>".to_owned();
    }
    if is_ipv4_maybe_port(tok) {
        return "<IP>".to_owned();
    }
    if is_duration(&lower) {
        return "<DUR>".to_owned();
    }
    if is_long_hex(tok) {
        return "<HEX>".to_owned();
    }
    if is_number(tok) {
        return "<NUM>".to_owned();
    }
    if let Some(rest) = tok.strip_prefix('#')
        && !rest.is_empty()
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        return "#<NUM>".to_owned();
    }
    if tok.contains('/') && !tok.contains("://") && !tok.starts_with("'<STR>'") {
        let mut parts = Vec::new();
        for seg in tok.split('/') {
            if seg.is_empty() {
                parts.push(String::new());
            } else if is_uuid(seg) {
                parts.push("<UUID>".to_owned());
            } else if is_long_hex(seg) {
                parts.push("<HEX>".to_owned());
            } else if is_number(seg) {
                parts.push("<NUM>".to_owned());
            } else {
                parts.push(seg.to_owned());
            }
        }
        return parts.join("/");
    }
    tok.to_owned()
}

fn is_iso_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 19
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
        && (b[10] == b'T' || b[10] == b't')
        && b[13] == b':'
        && b[16] == b':'
}

fn is_uuid(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 36 {
        return false;
    }
    for (idx, &ch) in b.iter().enumerate() {
        if matches!(idx, 8 | 13 | 18 | 23) {
            if ch != b'-' {
                return false;
            }
        } else if !ch.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

fn is_ipv4_maybe_port(s: &str) -> bool {
    let ip_part = s.split(':').next().unwrap_or(s);
    if let Some((_, port)) = s.split_once(':')
        && (port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()))
    {
        return false;
    } else if s.contains(':') && ip_part.is_empty() {
        return false;
    }
    let parts: Vec<&str> = ip_part.split('.').collect();
    if parts.len() != 4 {
        return false;
    }
    parts.iter().all(|p| p.parse::<u8>().is_ok())
}

fn is_duration(lower: &str) -> bool {
    for unit in ["ns", "us", "µs", "ms", "s"] {
        if let Some(num) = lower.strip_suffix(unit)
            && !num.is_empty()
            && is_number(num)
        {
            return true;
        }
    }
    false
}

fn is_long_hex(s: &str) -> bool {
    if let Some(rest) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        return rest.len() >= 4 && rest.bytes().all(|b| b.is_ascii_hexdigit());
    }
    s.len() >= 16
        && s.bytes().all(|b| b.is_ascii_hexdigit())
        && s.bytes().any(|b| b.is_ascii_alphabetic())
}

fn is_number(s: &str) -> bool {
    let s = s.strip_prefix('-').unwrap_or(s);
    if s.is_empty() {
        return false;
    }
    let mut dots = 0usize;
    for b in s.bytes() {
        if b == b'.' {
            dots += 1;
            if dots > 1 {
                return false;
            }
        } else if !b.is_ascii_digit() {
            return false;
        }
    }
    !s.starts_with('.') && !s.ends_with('.')
}

pub struct RawLogInput<'a> {
    pub timestamp_ms: i64,
    pub level: Option<&'a str>,
    pub severity_number: Option<i32>,
    pub service_name: String,
    pub environment: String,
    pub release_name: Option<String>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub body: String,
    pub attributes: Value,
}

pub fn build_extracted_log(input: RawLogInput<'_>) -> ExtractedLog {
    let (norm_level, norm_sev) = normalize_level_and_severity(input.level, input.severity_number);
    let capped_body: String = input.body.chars().take(MAX_LOG_BODY_LEN).collect();
    let (pattern_fingerprint, pattern_template) = normalize_log_template(&capped_body);
    ExtractedLog {
        id: uuid::Uuid::new_v4().simple().to_string(),
        timestamp_ms: input.timestamp_ms,
        level: norm_level,
        severity_number: norm_sev,
        service_name: if input.service_name.trim().is_empty() {
            "app".to_owned()
        } else {
            input.service_name.trim().chars().take(120).collect()
        },
        environment: if input.environment.trim().is_empty() {
            "production".to_owned()
        } else {
            input.environment.trim().chars().take(64).collect()
        },
        release_name: input
            .release_name
            .map(|r| r.trim().chars().take(120).collect::<String>())
            .filter(|r| !r.is_empty()),
        trace_id: input.trace_id.and_then(|t| normalize_hex_id(&t, 16, 32)),
        span_id: input.span_id.and_then(|s| normalize_hex_id(&s, 8, 16)),
        pattern_fingerprint,
        pattern_template,
        body: capped_body,
        attributes: if input.attributes.is_object() {
            input.attributes
        } else {
            json!({})
        },
    }
}

fn unwrap_sentry_attr(v: &Value) -> Value {
    if let Some(obj) = v.as_object()
        && let Some(inner) = obj.get("value")
        && (obj.contains_key("type") || obj.len() == 1)
    {
        return inner.clone();
    }
    v.clone()
}

/// Decode Sentry Structured Logs envelope item payload (`{"items":[...]}` or single log object).
pub fn extract_sentry_logs(
    payload: &[u8],
    envelope_header: &Value,
) -> Result<Vec<ExtractedLog>, DecodeError> {
    let raw: Value =
        serde_json::from_slice(payload).map_err(|_| DecodeError("invalid log JSON"))?;
    let items: Vec<&Value> = if let Some(arr) = raw.get("items").and_then(Value::as_array) {
        arr.iter().take(MAX_LOGS_PER_BATCH).collect()
    } else if raw.is_object() {
        vec![&raw]
    } else {
        return Err(DecodeError("invalid log item shape"));
    };

    let default_service = envelope_header
        .pointer("/sdk/name")
        .and_then(Value::as_str)
        .unwrap_or("app")
        .to_owned();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let mut attrs = Map::new();
        if let Some(raw_attrs) = obj.get("attributes").and_then(Value::as_object) {
            for (k, v) in raw_attrs {
                attrs.insert(k.clone(), unwrap_sentry_attr(v));
            }
        }
        let body = obj
            .get("body")
            .or_else(|| obj.get("message"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| item.to_string());
        let ts_ms = obj
            .get("timestamp")
            .and_then(parse_flexible_timestamp_ms)
            .unwrap_or(now_ms);
        let level = obj.get("level").and_then(Value::as_str);
        let sev = obj
            .get("severity_number")
            .and_then(Value::as_i64)
            .map(|n| n as i32);
        let trace_id = obj
            .get("trace_id")
            .or_else(|| attrs.get("sentry.trace_id"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let span_id = obj
            .get("span_id")
            .or_else(|| attrs.get("sentry.span_id"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let service_name = attrs
            .get("service.name")
            .or_else(|| attrs.get("sentry.origin"))
            .or_else(|| obj.get("logger"))
            .and_then(Value::as_str)
            .unwrap_or(&default_service)
            .to_owned();
        let environment = attrs
            .get("sentry.environment")
            .or_else(|| attrs.get("environment"))
            .or_else(|| obj.get("environment"))
            .and_then(Value::as_str)
            .unwrap_or("production")
            .to_owned();
        let release_name = attrs
            .get("sentry.release")
            .or_else(|| obj.get("release"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        out.push(build_extracted_log(RawLogInput {
            timestamp_ms: ts_ms,
            level,
            severity_number: sev,
            service_name,
            environment,
            release_name,
            trace_id,
            span_id,
            body,
            attributes: Value::Object(attrs),
        }));
    }
    Ok(out)
}

/// Parse a CLI-shipped NDJSON or plaintext log line into a canonical `ExtractedLog`.
pub fn parse_cli_log_line(
    line: &str,
    defaults: &CliLogDefaults,
    now_ms: i64,
) -> Option<ExtractedLog> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('{')
        && let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(trimmed)
    {
        let ts_ms = ["timestamp", "time", "ts", "@timestamp"]
            .iter()
            .find_map(|k| map.get(*k).and_then(parse_flexible_timestamp_ms))
            .unwrap_or(now_ms);
        let level_val = ["level", "severity", "lvl"]
            .iter()
            .find_map(|k| map.get(*k).cloned());
        let (level_str, sev_num) = match &level_val {
            Some(Value::String(s)) => (Some(s.as_str()), None),
            Some(Value::Number(n)) => (None, n.as_i64().map(|x| x as i32)),
            _ => (Some(defaults.default_level.as_str()), None),
        };
        let trace_id = ["trace_id", "traceId"]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_str).map(str::to_owned))
            .or_else(|| defaults.trace_id.clone());
        let span_id = ["span_id", "spanId"]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_str).map(str::to_owned));
        let service_name = ["service.name", "service", "app"]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_str).map(str::to_owned))
            .unwrap_or_else(|| defaults.service_name.clone());
        let environment = ["environment", "env"]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_str).map(str::to_owned))
            .unwrap_or_else(|| defaults.environment.clone());
        let release_name = map
            .get("release")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| defaults.release_name.clone());
        let body = ["message", "msg", "body", "log"]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_str).map(str::to_owned))
            .unwrap_or_else(|| serde_json::to_string(&map).unwrap_or_else(|_| trimmed.to_owned()));
        for reserved in [
            "timestamp",
            "time",
            "ts",
            "@timestamp",
            "level",
            "severity",
            "lvl",
            "message",
            "msg",
            "body",
            "log",
        ] {
            map.remove(reserved);
        }
        return Some(build_extracted_log(RawLogInput {
            timestamp_ms: ts_ms,
            level: level_str,
            severity_number: sev_num,
            service_name,
            environment,
            release_name,
            trace_id,
            span_id,
            body,
            attributes: Value::Object(map),
        }));
    }

    // Plaintext log line parsing: optional leading RFC3339, severity tag, and trace_id= / span_id=.
    let mut ts_ms = now_ms;
    let mut tokens = trimmed.split_whitespace().peekable();
    if let Some(&first) = tokens.peek()
        && is_iso_timestamp(first)
        && let Some(parsed) = parse_timestamp_str_ms(first)
    {
        ts_ms = parsed;
        tokens.next();
    }
    let mut detected_level: Option<&str> = None;
    let mut trace_id = defaults.trace_id.clone();
    let mut span_id = None;
    let mut body_parts = Vec::new();
    for tok in tokens {
        let stripped = tok.trim_matches(|c| matches!(c, '[' | ']' | ':' | ','));
        if detected_level.is_none()
            && matches!(
                stripped.to_ascii_uppercase().as_str(),
                "TRACE" | "DEBUG" | "INFO" | "WARN" | "WARNING" | "ERROR" | "FATAL"
            )
        {
            detected_level = Some(stripped);
            body_parts.push(tok);
            continue;
        }
        if let Some((k, v)) = tok.split_once('=') {
            let k_lower = k.to_ascii_lowercase();
            let v_clean = v.trim_matches(|c| matches!(c, '"' | '\'' | ','));
            if matches!(k_lower.as_str(), "level" | "lvl" | "severity") && detected_level.is_none()
            {
                detected_level = Some(v_clean);
            } else if matches!(k_lower.as_str(), "trace_id" | "traceid") && trace_id.is_none() {
                trace_id = Some(v_clean.to_owned());
            } else if matches!(k_lower.as_str(), "span_id" | "spanid") && span_id.is_none() {
                span_id = Some(v_clean.to_owned());
            }
        }
        body_parts.push(tok);
    }
    let body = if body_parts.is_empty() {
        trimmed.to_owned()
    } else {
        body_parts.join(" ")
    };
    Some(build_extracted_log(RawLogInput {
        timestamp_ms: ts_ms,
        level: detected_level.or(Some(defaults.default_level.as_str())),
        severity_number: None,
        service_name: defaults.service_name.clone(),
        environment: defaults.environment.clone(),
        release_name: defaults.release_name.clone(),
        trace_id,
        span_id,
        body,
        attributes: json!({}),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_log_templates_and_clusters_dynamic_values() {
        let a = "2026-12-05T19:00:01Z ERROR GET /orders/9912/items failed for user 'alice' from 10.24.1.9 in 45.2ms req=550e8400-e29b-41d4-a716-446655440000 trace_id=abcdef0123456789abcdef0123456789";
        let b = "2026-12-05T19:05:12Z ERROR GET /orders/104/items failed for user 'bob' from 10.24.8.44 in 120.7ms req=11111111-2222-3333-4444-555555555555 trace_id=0123456789abcdef0123456789abcdef";
        let (fp_a, tpl_a) = normalize_log_template(a);
        let (fp_b, tpl_b) = normalize_log_template(b);
        assert_eq!(tpl_a, tpl_b);
        assert_eq!(fp_a, fp_b);
        assert!(tpl_a.contains("/orders/<NUM>/items"));
        assert!(tpl_a.contains("from <IP> in <DUR>"));
        assert!(tpl_a.contains("req=<UUID>"));
        assert!(tpl_a.contains("trace_id=<HEX>"));
    }

    #[test]
    fn extracts_sentry_structured_logs_item_and_single_object() {
        let payload = json!({
            "items": [{
                "timestamp": 1764974880.25,
                "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
                "span_id": "00f067aa0ba902b7",
                "level": "error",
                "body": "Checkout payment failed for order 8821",
                "attributes": {
                    "service.name": {"value": "rails-shop", "type": "string"},
                    "sentry.environment": {"value": "production", "type": "string"},
                    "sentry.release": {"value": "rails-shop@1.2.0", "type": "string"},
                    "order_id": {"value": 8821, "type": "integer"}
                }
            }]
        });
        let logs = extract_sentry_logs(
            payload.to_string().as_bytes(),
            &json!({"sdk":{"name":"sentry.ruby.rails"}}),
        )
        .unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].level, "error");
        assert_eq!(logs[0].severity_number, 17);
        assert_eq!(logs[0].service_name, "rails-shop");
        assert_eq!(
            logs[0].trace_id.as_deref(),
            Some("4bf92f3577b34da6a3ce929d0e0e4736")
        );
        assert_eq!(logs[0].attributes["order_id"], 8821);
    }

    #[test]
    fn parses_cli_ndjson_pino_and_plaintext_log_lines() {
        let defaults = CliLogDefaults::default();
        let json_line = r#"{"level":50,"time":1764974880123,"service":"nextjs-web","traceId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","msg":"Upstream DB timeout after 250ms"}"#;
        let parsed = parse_cli_log_line(json_line, &defaults, 1000).unwrap();
        assert_eq!(parsed.level, "error");
        assert_eq!(parsed.severity_number, 17);
        assert_eq!(parsed.service_name, "nextjs-web");
        assert_eq!(parsed.timestamp_ms, 1764974880123);
        assert_eq!(
            parsed.trace_id.as_deref(),
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        );

        let plain = "2026-12-05T19:00:00Z WARN cache miss key='prod:12' trace_id=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let p2 = parse_cli_log_line(plain, &defaults, 1000).unwrap();
        assert_eq!(p2.level, "warn");
        assert_eq!(p2.severity_number, 13);
        assert_eq!(
            p2.trace_id.as_deref(),
            Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        );
        assert!(p2.timestamp_ms > 1_700_000_000_000);
    }

    #[test]
    fn normalizes_parenthesized_durations_and_spaced_rails_timestamps() {
        let (_, tpl_req) = normalize_log_template("POST /graphql -> 200 (20.42ms) status=[500]");
        assert_eq!(tpl_req, "POST /graphql -> <NUM> (<DUR>) status=[<NUM>]");

        let (fp_a, tpl_a) =
            normalize_log_template("Started POST \"/graphql\" for at 2026-12-06 17:06:02 -0600");
        let (fp_b, tpl_b) =
            normalize_log_template("Started POST \"/graphql\" for at 2026-12-06 17:06:59.125 UTC");
        assert_eq!(tpl_a, "Started POST '<STR>' for at <TS>");
        assert_eq!(tpl_a, tpl_b);
        assert_eq!(fp_a, fp_b);
    }
}
