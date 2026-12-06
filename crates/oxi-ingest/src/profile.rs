//! Bounded Sentry Sample Format v1 (`"profile"`) parser and call-stack summary builder.

use crate::{DecodeError, apm::EpochMicros};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

pub const MAX_PROFILE: usize = 4 * 1024 * 1024;
const MAX_FRAMES: usize = 2048;
const MAX_STACKS: usize = 2048;
const MAX_SAMPLES: usize = 10_000;
const MAX_TOP_FUNCTIONS: usize = 30;

#[derive(Clone, Debug)]
pub struct ExtractedProfile {
    pub profile_id: String,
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
    pub compact_payload: Vec<u8>,
}

impl ExtractedProfile {
    pub fn reconcile_transaction_name(&mut self, tx_name: &str) {
        if tx_name.trim().is_empty() || tx_name == "<unlabeled>" || self.transaction_name == tx_name
        {
            return;
        }
        let cleaned: String = tx_name.chars().take(240).collect();
        self.transaction_name = cleaned.clone();
        if let Ok(mut doc) = serde_json::from_slice::<Value>(&self.compact_payload) {
            doc["transaction"] = Value::String(cleaned);
            if let Ok(bytes) = serde_json::to_vec(&doc) {
                self.compact_payload = bytes;
            }
        }
    }
}

pub fn extract_profile(
    payload: &[u8],
    envelope_header: &Value,
) -> Result<Option<ExtractedProfile>, DecodeError> {
    let raw: RawProfileEnvelope =
        serde_json::from_slice(payload).map_err(|_| DecodeError("invalid profile JSON"))?;
    let Some(profile_body) = raw.profile else {
        return Ok(None);
    };
    if profile_body.samples.is_empty()
        || profile_body.frames.is_empty()
        || profile_body.stacks.is_empty()
    {
        return Ok(None);
    }

    let raw_id = raw
        .event_id
        .as_deref()
        .or_else(|| envelope_header.get("event_id").and_then(Value::as_str));
    let profile_id = match raw_id.and_then(|s| uuid::Uuid::parse_str(s).ok()) {
        Some(u) => u.simple().to_string(),
        None => uuid::Uuid::new_v4().simple().to_string(),
    };

    let tx_meta = raw.transaction.as_ref();
    let transaction_id = tx_meta
        .and_then(|t| t.id.as_deref())
        .and_then(|s| uuid::Uuid::parse_str(s).ok())
        .map(|u| u.simple().to_string());
    let trace_id = tx_meta
        .and_then(|t| t.trace_id.as_deref())
        .map(normalize_hex_id)
        .filter(|s| !s.is_empty());
    let transaction_name: String = tx_meta
        .and_then(|t| t.name.as_deref())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("<unlabeled>")
        .chars()
        .take(240)
        .collect();
    let environment: String = raw
        .environment
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("production")
        .chars()
        .take(64)
        .collect();
    let release_name: Option<String> = raw
        .release
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.chars().take(128).collect());
    let platform: String = raw
        .platform
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_ascii_lowercase()
        .chars()
        .take(32)
        .collect();
    let timestamp_ms = raw.timestamp.map(|t| t.0 / 1000).unwrap_or_else(now_millis);

    let frames: Vec<NormalizedFrame> = profile_body
        .frames
        .into_iter()
        .take(MAX_FRAMES)
        .map(|f| {
            let func = f
                .function
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "<anonymous>".to_owned());
            let module = f.module.filter(|s| !s.trim().is_empty());
            let filename = f
                .filename
                .or(f.abs_path)
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.chars().take(200).collect());
            NormalizedFrame {
                function: func.chars().take(200).collect(),
                module: module.map(|s| s.chars().take(120).collect()),
                filename,
                lineno: f.lineno.filter(|&l| l >= 0),
                in_app: f.in_app.unwrap_or(false),
            }
        })
        .collect();

    let frame_count = frames.len();
    let stacks: Vec<Vec<usize>> = profile_body
        .stacks
        .into_iter()
        .take(MAX_STACKS)
        .map(|st| {
            st.into_iter()
                .filter(|&idx| idx < frame_count)
                .take(256)
                .collect()
        })
        .collect();
    let stack_count = stacks.len();

    let mut samples: Vec<NormalizedSample> = profile_body
        .samples
        .into_iter()
        .filter(|s| s.stack_id < stack_count)
        .take(MAX_SAMPLES)
        .map(|s| NormalizedSample {
            stack_id: s.stack_id,
            elapsed_us: s.elapsed_since_start_ns.map(|ns| ns.0 / 1000).unwrap_or(0),
            thread_id: s.thread_id.map(|t| t.0).unwrap_or_else(|| "0".to_owned()),
        })
        .collect();
    if samples.is_empty() {
        return Ok(None);
    }
    samples.sort_by_key(|s| s.elapsed_us);

    let max_elapsed_us = samples.iter().map(|s| s.elapsed_us).max().unwrap_or(0);
    let min_elapsed_us = samples.iter().map(|s| s.elapsed_us).min().unwrap_or(0);
    let duration_us = max_elapsed_us
        .saturating_sub(min_elapsed_us)
        .max(max_elapsed_us);
    let total_samples = samples.len() as u64;
    let duration_ms = round2(duration_us as f64 / 1000.0);
    let avg_sample_ms = (duration_us as f64 / 1000.0) / total_samples.max(1) as f64;

    let mut in_app_leaf_samples = 0u64;
    let mut fn_stats: HashMap<(String, String, bool), FnAccum> = HashMap::new();

    for sample in &samples {
        let st = &stacks[sample.stack_id];
        if st.is_empty() {
            continue;
        }
        // Sentry Sample Format v1 orders stacks leaf-to-root (st[0] is leaf self-time).
        let leaf = &frames[st[0]];
        if leaf.in_app {
            in_app_leaf_samples += 1;
        }
        let leaf_display = format_fn_name(leaf.module.as_deref(), &leaf.function);
        let leaf_key = (
            leaf_display.clone(),
            leaf.filename.clone().unwrap_or_default(),
            leaf.in_app,
        );
        let leaf_entry = fn_stats.entry(leaf_key).or_insert_with(|| FnAccum {
            function: leaf_display,
            module: leaf.module.clone(),
            filename: leaf.filename.clone(),
            lineno: leaf.lineno,
            in_app: leaf.in_app,
            self_samples: 0,
            total_samples: 0,
        });
        leaf_entry.self_samples += 1;

        let mut seen_in_sample: HashSet<(String, String, bool)> = HashSet::with_capacity(st.len());
        for &fidx in st {
            let f = &frames[fidx];
            let disp = format_fn_name(f.module.as_deref(), &f.function);
            let key = (
                disp.clone(),
                f.filename.clone().unwrap_or_default(),
                f.in_app,
            );
            if seen_in_sample.insert(key.clone()) {
                let entry = fn_stats.entry(key).or_insert_with(|| FnAccum {
                    function: disp,
                    module: f.module.clone(),
                    filename: f.filename.clone(),
                    lineno: f.lineno,
                    in_app: f.in_app,
                    self_samples: 0,
                    total_samples: 0,
                });
                entry.total_samples += 1;
            }
        }
    }

    let mut ranked: Vec<FnAccum> = fn_stats.into_values().collect();
    ranked.sort_by(|a, b| {
        b.self_samples
            .cmp(&a.self_samples)
            .then_with(|| b.in_app.cmp(&a.in_app))
            .then_with(|| b.total_samples.cmp(&a.total_samples))
            .then_with(|| a.function.cmp(&b.function))
    });
    ranked.truncate(MAX_TOP_FUNCTIONS);

    let top_function = ranked
        .iter()
        .find(|f| f.in_app && f.self_samples > 0)
        .or_else(|| ranked.iter().find(|f| f.self_samples > 0))
        .or_else(|| ranked.first())
        .map(|f| f.function.clone());

    let top_functions: Vec<Value> = ranked
        .iter()
        .map(|f| {
            let self_pct = round2((f.self_samples as f64 / total_samples as f64) * 100.0);
            let total_pct = round2((f.total_samples as f64 / total_samples as f64) * 100.0);
            json!({
                "function": f.function,
                "module": f.module,
                "filename": f.filename,
                "lineno": f.lineno,
                "in_app": f.in_app,
                "self_samples": f.self_samples,
                "total_samples": f.total_samples,
                "self_pct": self_pct,
                "total_pct": total_pct,
                "self_ms": round2(f.self_samples as f64 * avg_sample_ms),
                "total_ms": round2(f.total_samples as f64 * avg_sample_ms),
            })
        })
        .collect();

    let in_app_sample_pct = round2((in_app_leaf_samples as f64 / total_samples as f64) * 100.0);
    let compact = json!({
        "profile_id": profile_id,
        "transaction_id": transaction_id,
        "trace_id": trace_id,
        "transaction": transaction_name,
        "platform": platform,
        "sample_count": total_samples,
        "duration_ms": duration_ms,
        "in_app_sample_pct": in_app_sample_pct,
        "top_function": top_function,
        "top_functions": top_functions,
        "frames": frames,
        "stacks": stacks,
        "samples": samples,
    });

    Ok(Some(ExtractedProfile {
        profile_id,
        transaction_id,
        trace_id,
        transaction_name,
        environment,
        release_name,
        platform,
        timestamp_ms,
        duration_us,
        sample_count: total_samples.min(u32::MAX as u64) as u32,
        top_function,
        compact_payload: compact.to_string().into_bytes(),
    }))
}

fn format_fn_name(module: Option<&str>, function: &str) -> String {
    if let Some(m) = module
        && !function.contains('#')
        && !function.contains('.')
        && !function.contains("::")
    {
        return format!("{m}#{function}");
    }
    function.to_owned()
}

fn normalize_hex_id(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_hexdigit())
        .collect::<String>()
        .to_ascii_lowercase()
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[derive(Serialize)]
struct NormalizedFrame {
    function: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    module: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filename: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lineno: Option<i64>,
    in_app: bool,
}

#[derive(Serialize)]
struct NormalizedSample {
    stack_id: usize,
    elapsed_us: u64,
    thread_id: String,
}

struct FnAccum {
    function: String,
    module: Option<String>,
    filename: Option<String>,
    lineno: Option<i64>,
    in_app: bool,
    self_samples: u64,
    total_samples: u64,
}

#[derive(Deserialize)]
struct RawProfileEnvelope {
    event_id: Option<String>,
    platform: Option<String>,
    environment: Option<String>,
    release: Option<String>,
    timestamp: Option<EpochMicros>,
    transaction: Option<RawProfileTransaction>,
    profile: Option<RawProfileBody>,
}

#[derive(Deserialize)]
struct RawProfileTransaction {
    id: Option<String>,
    name: Option<String>,
    trace_id: Option<String>,
}

#[derive(Deserialize)]
struct RawProfileBody {
    #[serde(default)]
    frames: Vec<RawFrame>,
    #[serde(default)]
    stacks: Vec<Vec<usize>>,
    #[serde(default)]
    samples: Vec<RawSample>,
}

#[derive(Deserialize)]
struct RawFrame {
    function: Option<String>,
    module: Option<String>,
    filename: Option<String>,
    abs_path: Option<String>,
    lineno: Option<i64>,
    in_app: Option<bool>,
}

#[derive(Deserialize)]
struct RawSample {
    stack_id: usize,
    elapsed_since_start_ns: Option<U64Str>,
    thread_id: Option<StringOrInt>,
}

struct U64Str(u64);

impl<'de> Deserialize<'de> for U64Str {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = U64Str;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("u64 or stringified u64")
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(U64Str(v))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(U64Str(v.max(0) as u64))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                v.trim()
                    .parse::<u64>()
                    .map(U64Str)
                    .map_err(|_| E::custom("invalid integer string"))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

struct StringOrInt(String);

impl<'de> Deserialize<'de> for StringOrInt {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = StringOrInt;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("string or integer thread id")
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StringOrInt(v.to_string()))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(StringOrInt(v.to_string()))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StringOrInt(v.chars().take(64).collect()))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_sentry_ruby_profile_leaf_to_root_hotspots() {
        let payload = json!({
            "event_id": "11111111111141118111111111111111",
            "platform": "ruby",
            "environment": "production",
            "release": "rails-shop@1.0.0",
            "timestamp": "2026-12-06T03:45:00Z",
            "transaction": {
                "id": "22222222222242228222222222222222",
                "name": "OrdersController#show",
                "trace_id": "abcdef0123456789abcdef0123456789",
                "active_thread_id": "0"
            },
            "profile": {
                "frames": [
                    {"function": "compute_digest", "module": "TaxSignatureCalculator", "filename": "app/services/tax_signature_calculator.rb", "lineno": 14, "in_app": true},
                    {"function": "present", "module": "OrderSummaryPresenter", "filename": "app/presenters/order_summary_presenter.rb", "lineno": 18, "in_app": true},
                    {"function": "call", "filename": "gems/actionpack/action.rb", "lineno": 40, "in_app": false}
                ],
                "stacks": [
                    [0, 1, 2],
                    [1, 2]
                ],
                "samples": [
                    {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "10000000"},
                    {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "20000000"},
                    {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "30000000"},
                    {"stack_id": 1, "thread_id": 0, "elapsed_since_start_ns": 40000000}
                ]
            }
        });

        let extracted = extract_profile(payload.to_string().as_bytes(), &json!({}))
            .unwrap()
            .expect("non-empty profile");
        assert_eq!(extracted.transaction_name, "OrdersController#show");
        assert_eq!(
            extracted.transaction_id.as_deref(),
            Some("22222222222242228222222222222222")
        );
        assert_eq!(extracted.sample_count, 4);
        assert_eq!(extracted.duration_us, 40_000);
        assert_eq!(
            extracted.top_function.as_deref(),
            Some("TaxSignatureCalculator#compute_digest")
        );

        let parsed: Value = serde_json::from_slice(&extracted.compact_payload).unwrap();
        assert_eq!(parsed["in_app_sample_pct"], 100.0);
        let top = &parsed["top_functions"][0];
        assert_eq!(top["function"], "TaxSignatureCalculator#compute_digest");
        assert_eq!(top["self_samples"], 3);
        assert_eq!(top["total_samples"], 3);
        assert_eq!(top["self_pct"], 75.0);
    }

    #[test]
    fn empty_profile_returns_none() {
        assert!(extract_profile(b"{}", &json!({})).unwrap().is_none());
        let no_samples = json!({
            "profile": {"frames": [{"function": "a"}], "stacks": [[0]], "samples": []}
        });
        assert!(
            extract_profile(no_samples.to_string().as_bytes(), &json!({}))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn zero_self_in_app_frames_rank_ahead_of_zero_self_middleware_wrappers() {
        let mut frames = vec![
            json!({"function": "Digest::Class.digest", "filename": "digest.rb", "lineno": 1, "in_app": false}),
            json!({"function": "compute_digest", "module": "TaxSignatureCalculator", "filename": "app/services/tax_signature_calculator.rb", "lineno": 8, "in_app": true}),
            json!({"function": "Kernel#sleep", "filename": "kernel.rb", "lineno": 1, "in_app": false}),
        ];
        for idx in 0..35 {
            frames.push(json!({
                "function": format!("Middleware{idx:02}#call"),
                "filename": format!("gems/rack/mw_{idx:02}.rb"),
                "lineno": 10,
                "in_app": false
            }));
        }
        let wrapper_stack: Vec<usize> = (3..38).collect();
        let mut hot_stack = vec![0, 1];
        hot_stack.extend(wrapper_stack.iter().copied());
        let mut sleep_stack = vec![2];
        sleep_stack.extend(wrapper_stack.iter().copied());

        let payload = json!({
            "contexts": { "trace": { "name": "OrdersController#show" } },
            "profile": {
                "frames": frames,
                "stacks": [hot_stack, sleep_stack],
                "samples": [
                    {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "10000000"},
                    {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "20000000"},
                    {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "30000000"},
                    {"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "40000000"},
                    {"stack_id": 1, "thread_id": "0", "elapsed_since_start_ns": "50000000"}
                ]
            }
        });

        let extracted = extract_profile(payload.to_string().as_bytes(), &json!({}))
            .unwrap()
            .expect("non-empty profile");
        let parsed: Value = serde_json::from_slice(&extracted.compact_payload).unwrap();
        let top_functions = parsed["top_functions"].as_array().unwrap();
        assert_eq!(top_functions.len(), 30);
        let idx = top_functions
            .iter()
            .position(|f| f["function"] == "TaxSignatureCalculator#compute_digest")
            .expect("in_app caller should remain in top_functions ahead of zero-self wrappers");
        assert_eq!(idx, 2);
    }
}
