//! Native OpenTelemetry (OTLP) HTTP trace decoder supporting both
//! `application/x-protobuf` and `application/json`. Converts OTLP spans into
//! canonical Oxiscope APM transactions and exception span events into grouped
//! error issues linked by `trace_id`.

use crate::{
    DecodeError,
    apm::{
        ExtractedTransaction, MAX_SPANS_PER_TX, SpanMetricInput, compute_span_metrics,
        format_code_handler, format_http_route, infer_segment, is_low_cardinality_http_placeholder,
        looks_like_http_route, normalize_sample_rate, normalize_url_path_template, parse_json_f64,
        promote_graphql_transaction_name,
    },
    decompress_if_needed, dialect,
    logs::{ExtractedLog, RawLogInput, build_extracted_log},
};
use prost::Message;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};

pub const MAX_OTLP_DECODED: usize = 16 * 1024 * 1024;

#[derive(Debug, Default)]
pub struct OtlpDecoded {
    pub transactions: Vec<ExtractedTransaction>,
    pub events: Vec<Value>,
    pub span_count: usize,
}

#[derive(Debug, Default)]
pub struct OtlpRawBatch {
    pub spans: Vec<OtlpSpan>,
    pub events: Vec<Value>,
    pub span_count: usize,
}

pub fn encode_otlp_response_proto(rejected_spans: i64) -> Vec<u8> {
    let resp = wire::ExportTraceServiceResponse {
        partial_success: if rejected_spans > 0 {
            Some(wire::ExportTracePartialSuccess {
                rejected_spans,
                error_message: String::new(),
            })
        } else {
            None
        },
    };
    resp.encode_to_vec()
}

pub fn encode_otlp_logs_response_proto(rejected_log_records: i64) -> Vec<u8> {
    let resp = wire::ExportLogsServiceResponse {
        partial_success: if rejected_log_records > 0 {
            Some(wire::ExportLogsPartialSuccess {
                rejected_log_records,
                error_message: String::new(),
            })
        } else {
            None
        },
    };
    resp.encode_to_vec()
}

pub fn encode_sample_otlp_logs_proto(
    service_name: &str,
    trace_id_bytes: &[u8],
    base_ns: u64,
    body: &str,
    severity_number: i32,
    severity_text: &str,
) -> Vec<u8> {
    let kv = |k: &str, v: &str| wire::KeyValue {
        key: k.to_owned(),
        value: Some(wire::AnyValue {
            value: Some(wire::any_value::Value::StringValue(v.to_owned())),
        }),
    };
    wire::ExportLogsServiceRequest {
        resource_logs: vec![wire::ResourceLogs {
            resource: Some(wire::Resource {
                attributes: vec![
                    kv("service.name", service_name),
                    kv("deployment.environment.name", "production"),
                ],
            }),
            scope_logs: vec![wire::ScopeLogs {
                scope: Some(wire::InstrumentationScope {
                    name: "oxiscope-sample".into(),
                    version: "1.0.0".into(),
                }),
                log_records: vec![wire::LogRecord {
                    time_unix_nano: base_ns,
                    severity_number,
                    severity_text: severity_text.to_owned(),
                    body: Some(wire::AnyValue {
                        value: Some(wire::any_value::Value::StringValue(body.to_owned())),
                    }),
                    attributes: vec![kv("log.source", "otlp")],
                    dropped_attributes_count: 0,
                    flags: 0,
                    trace_id: trace_id_bytes.to_vec(),
                    span_id: vec![0x01; 8],
                    observed_time_unix_nano: base_ns,
                    event_name: String::new(),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

pub fn encode_sample_otlp_trace_proto(
    tx_name: &str,
    service_name: &str,
    base_ns: u64,
    child_sql_spans: usize,
) -> Vec<u8> {
    let kv = |k: &str, v: &str| wire::KeyValue {
        key: k.to_owned(),
        value: Some(wire::AnyValue {
            value: Some(wire::any_value::Value::StringValue(v.to_owned())),
        }),
    };
    let trace_id = vec![0xab; 16];
    let root_id = vec![0x01; 8];
    let mut spans = Vec::with_capacity(1 + child_sql_spans);
    spans.push(wire::Span {
        trace_id: trace_id.clone(),
        span_id: root_id.clone(),
        trace_state: String::new(),
        parent_span_id: vec![],
        name: tx_name.to_owned(),
        kind: 2,
        start_time_unix_nano: base_ns,
        end_time_unix_nano: base_ns + 28_000_000,
        attributes: vec![kv("http.request.method", "GET"), kv("http.route", tx_name)],
        events: vec![],
        status: None,
    });
    for i in 0..child_sql_spans {
        let s0 = base_ns + ((i as u64) + 1) * 2_000_000;
        spans.push(wire::Span {
            trace_id: trace_id.clone(),
            span_id: vec![0x10 + (i as u8); 8],
            trace_state: String::new(),
            parent_span_id: root_id.clone(),
            name: "SELECT items".to_owned(),
            kind: 3,
            start_time_unix_nano: s0,
            end_time_unix_nano: s0 + 1_200_000,
            attributes: vec![
                kv("db.system", "postgresql"),
                kv(
                    "db.query.text",
                    &format!("SELECT \"items\".* FROM \"items\" WHERE \"id\" = {}", i + 1),
                ),
            ],
            events: vec![],
            status: None,
        });
    }
    wire::ExportTraceServiceRequest {
        resource_spans: vec![wire::ResourceSpans {
            resource: Some(wire::Resource {
                attributes: vec![
                    kv("service.name", service_name),
                    kv("telemetry.sdk.language", "nodejs"),
                    kv("deployment.environment.name", "production"),
                ],
            }),
            scope_spans: vec![wire::ScopeSpans {
                scope: None,
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
    .encode_to_vec()
}

pub fn decode_otlp_traces(
    body: &[u8],
    encoding: &str,
    content_type: &str,
) -> Result<OtlpDecoded, DecodeError> {
    let raw = decode_otlp_trace_batch(body, encoding, content_type)?;
    let transactions = assemble_transactions(raw.spans);
    Ok(OtlpDecoded {
        transactions,
        events: raw.events,
        span_count: raw.span_count,
    })
}

pub fn decode_otlp_trace_batch(
    body: &[u8],
    encoding: &str,
    content_type: &str,
) -> Result<OtlpRawBatch, DecodeError> {
    let decoded = decompress_if_needed(
        body,
        encoding,
        MAX_OTLP_DECODED,
        "decoded OTLP payload exceeds 16 MiB",
    )?;
    let ct = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let is_json =
        ct.contains("json") || (ct.is_empty() && decoded.trim_ascii_start().starts_with(b"{"));

    let mut spans = if is_json {
        parse_json_otlp(&decoded)?
    } else {
        parse_proto_otlp(&decoded)?
    };
    let span_count = spans.len();
    let events = extract_span_events(&mut spans);
    Ok(OtlpRawBatch {
        spans,
        events,
        span_count,
    })
}

pub fn decode_otlp_logs(
    body: &[u8],
    encoding: &str,
    content_type: &str,
) -> Result<Vec<ExtractedLog>, DecodeError> {
    let decoded = decompress_if_needed(
        body,
        encoding,
        MAX_OTLP_DECODED,
        "decoded OTLP payload exceeds 16 MiB",
    )?;
    let ct = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let is_json =
        ct.contains("json") || (ct.is_empty() && decoded.trim_ascii_start().starts_with(b"{"));

    if is_json {
        parse_json_otlp_logs(&decoded)
    } else {
        parse_proto_otlp_logs(&decoded)
    }
}

fn any_val_to_body_str(val: Option<Value>) -> String {
    match val {
        Some(Value::String(s)) => s,
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn parse_proto_otlp_logs(bytes: &[u8]) -> Result<Vec<ExtractedLog>, DecodeError> {
    let req = wire::ExportLogsServiceRequest::decode(bytes)
        .map_err(|_| DecodeError("invalid OTLP logs protobuf"))?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let mut out = Vec::new();
    for rl in req.resource_logs {
        let res_attrs = rl
            .resource
            .map(|r| kvs_to_map(r.attributes))
            .unwrap_or_default();
        let (service_name, environment, release, _) = extract_resource_meta(&res_attrs);
        for sl in rl.scope_logs {
            let scope_name = sl
                .scope
                .as_ref()
                .map(|s| s.name.clone())
                .filter(|s| !s.is_empty());
            for rec in sl.log_records {
                let ns = if rec.time_unix_nano > 0 {
                    rec.time_unix_nano
                } else {
                    rec.observed_time_unix_nano
                };
                let ts_ms = if ns > 0 {
                    (ns / 1_000_000) as i64
                } else {
                    now_ms
                };
                let mut attrs = kvs_to_map(rec.attributes);
                if let Some(ref sn) = scope_name {
                    attrs
                        .entry("scope.name".to_owned())
                        .or_insert_with(|| Value::String(sn.clone()));
                }
                if !rec.event_name.is_empty() {
                    attrs
                        .entry("event.name".to_owned())
                        .or_insert_with(|| Value::String(rec.event_name));
                }
                let trace_id = if rec.trace_id.is_empty() {
                    None
                } else {
                    Some(hex_lower(&rec.trace_id))
                };
                let span_id = if rec.span_id.is_empty() {
                    None
                } else {
                    Some(hex_lower(&rec.span_id))
                };
                let body = any_val_to_body_str(rec.body.and_then(any_to_json));
                let sev_text =
                    (!rec.severity_text.is_empty()).then_some(rec.severity_text.as_str());
                let sev_num = (rec.severity_number > 0).then_some(rec.severity_number);
                let attr_obj: Map<String, Value> = attrs.into_iter().collect();
                out.push(build_extracted_log(RawLogInput {
                    timestamp_ms: ts_ms,
                    level: sev_text,
                    severity_number: sev_num,
                    service_name: service_name.clone(),
                    environment: environment.clone(),
                    release_name: release.clone(),
                    trace_id,
                    span_id,
                    body,
                    attributes: Value::Object(attr_obj),
                }));
            }
        }
    }
    Ok(out)
}

fn parse_json_otlp_logs(bytes: &[u8]) -> Result<Vec<ExtractedLog>, DecodeError> {
    let req: json_wire::ExportLogsServiceRequest =
        serde_json::from_slice(bytes).map_err(|_| DecodeError("invalid OTLP logs JSON"))?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let mut out = Vec::new();
    for rl in req.resource_logs {
        let res_attrs = rl
            .resource
            .map(|r| json_kvs_to_map(r.attributes))
            .unwrap_or_default();
        let (service_name, environment, release, _) = extract_resource_meta(&res_attrs);
        for sl in rl.scope_logs {
            for rec in sl.log_records {
                let ns = rec
                    .time_unix_nano
                    .or(rec.observed_time_unix_nano)
                    .map(|t| t.0)
                    .unwrap_or(0);
                let ts_ms = if ns > 0 {
                    (ns / 1_000_000) as i64
                } else {
                    now_ms
                };
                let attrs = json_kvs_to_map(rec.attributes);
                let trace_id = rec.trace_id.as_deref().map(clean_hex_id);
                let span_id = rec.span_id.as_deref().map(clean_hex_id);
                let body = any_val_to_body_str(rec.body.and_then(json_any_to_value));
                let sev_text = rec.severity_text.as_deref().filter(|s| !s.is_empty());
                let sev_num = rec.severity_number.map(|s| s.0).filter(|n| *n > 0);
                let attr_obj: Map<String, Value> = attrs.into_iter().collect();
                out.push(build_extracted_log(RawLogInput {
                    timestamp_ms: ts_ms,
                    level: sev_text,
                    severity_number: sev_num,
                    service_name: service_name.clone(),
                    environment: environment.clone(),
                    release_name: release.clone(),
                    trace_id,
                    span_id,
                    body,
                    attributes: Value::Object(attr_obj),
                }));
            }
        }
    }
    Ok(out)
}

#[derive(Clone, Debug)]
pub struct OtlpSpan {
    pub trace_id: String,
    pub span_id: String,
    pub trace_state: String,
    pub parent_span_id: String,
    name: String,
    pub kind: i32,
    start_ns: u64,
    end_ns: u64,
    status_code: i32,
    pub service_name: String,
    environment: String,
    release: Option<String>,
    platform: String,
    attrs: HashMap<String, Value>,
    events: Vec<NormEvent>,
}

#[derive(Clone, Debug)]
struct NormEvent {
    time_ns: u64,
    name: String,
    attrs: HashMap<String, Value>,
}

fn parse_proto_otlp(bytes: &[u8]) -> Result<Vec<OtlpSpan>, DecodeError> {
    let req = wire::ExportTraceServiceRequest::decode(bytes)
        .map_err(|_| DecodeError("invalid OTLP protobuf"))?;
    let mut out = Vec::new();
    for rs in req.resource_spans {
        let res_attrs = rs
            .resource
            .map(|r| kvs_to_map(r.attributes))
            .unwrap_or_default();
        let (service_name, environment, release, platform) = extract_resource_meta(&res_attrs);
        for ss in rs.scope_spans {
            for s in ss.spans {
                let trace_id = hex_lower(&s.trace_id);
                let span_id = hex_lower(&s.span_id);
                if trace_id.is_empty() || span_id.is_empty() {
                    continue;
                }
                let parent_span_id = hex_lower(&s.parent_span_id);
                let attrs = kvs_to_map(s.attributes);
                let status_code = s.status.map(|st| st.code).unwrap_or(0);
                let events = s
                    .events
                    .into_iter()
                    .map(|ev| NormEvent {
                        time_ns: ev.time_unix_nano,
                        name: ev.name,
                        attrs: kvs_to_map(ev.attributes),
                    })
                    .collect();
                out.push(OtlpSpan {
                    trace_id,
                    span_id,
                    trace_state: s.trace_state,
                    parent_span_id,
                    name: s.name,
                    kind: s.kind,
                    start_ns: s.start_time_unix_nano,
                    end_ns: s.end_time_unix_nano.max(s.start_time_unix_nano),
                    status_code,
                    service_name: service_name.clone(),
                    environment: environment.clone(),
                    release: release.clone(),
                    platform: platform.clone(),
                    attrs,
                    events,
                });
            }
        }
    }
    Ok(out)
}

fn parse_json_otlp(bytes: &[u8]) -> Result<Vec<OtlpSpan>, DecodeError> {
    let req: json_wire::ExportTraceServiceRequest =
        serde_json::from_slice(bytes).map_err(|_| DecodeError("invalid OTLP JSON"))?;
    let mut out = Vec::new();
    for rs in req.resource_spans {
        let res_attrs = rs
            .resource
            .map(|r| json_kvs_to_map(r.attributes))
            .unwrap_or_default();
        let (service_name, environment, release, platform) = extract_resource_meta(&res_attrs);
        for ss in rs.scope_spans {
            for s in ss.spans {
                let trace_id = s.trace_id.as_deref().map(clean_hex_id).unwrap_or_default();
                let span_id = s.span_id.as_deref().map(clean_hex_id).unwrap_or_default();
                if trace_id.is_empty() || span_id.is_empty() {
                    continue;
                }
                let parent_span_id = s
                    .parent_span_id
                    .as_deref()
                    .map(clean_hex_id)
                    .unwrap_or_default();
                let attrs = json_kvs_to_map(s.attributes);
                let status_code = s.status.and_then(|st| st.code.map(|c| c.0)).unwrap_or(0);
                let start_ns = s.start_time_unix_nano.map(|t| t.0).unwrap_or(0);
                let end_ns = s
                    .end_time_unix_nano
                    .map(|t| t.0)
                    .unwrap_or(start_ns)
                    .max(start_ns);
                let events = s
                    .events
                    .into_iter()
                    .map(|ev| NormEvent {
                        time_ns: ev.time_unix_nano.map(|t| t.0).unwrap_or(start_ns),
                        name: ev.name.unwrap_or_default(),
                        attrs: json_kvs_to_map(ev.attributes),
                    })
                    .collect();
                out.push(OtlpSpan {
                    trace_id,
                    span_id,
                    trace_state: s.trace_state.unwrap_or_default(),
                    parent_span_id,
                    name: s.name.unwrap_or_default(),
                    kind: s.kind.map(|k| k.0).unwrap_or(0),
                    start_ns,
                    end_ns,
                    status_code,
                    service_name: service_name.clone(),
                    environment: environment.clone(),
                    release: release.clone(),
                    platform: platform.clone(),
                    attrs,
                    events,
                });
            }
        }
    }
    Ok(out)
}

pub fn span_is_local_root_candidate(spans: &[OtlpSpan]) -> bool {
    let span_ids: HashSet<&str> = spans.iter().map(|s| s.span_id.as_str()).collect();
    spans.iter().any(|s| {
        s.parent_span_id.is_empty()
            || (matches!(s.kind, 2 | 5) && !span_ids.contains(s.parent_span_id.as_str()))
    })
}

fn extract_span_events(spans: &mut [OtlpSpan]) -> Vec<Value> {
    let mut error_events = Vec::new();
    for span in spans {
        for ev in std::mem::take(&mut span.events) {
            if ev.name == "exception" {
                let exc_type = attr_str(&ev.attrs, "exception.type").unwrap_or("OtelException");
                let exc_val = attr_str(&ev.attrs, "exception.message").unwrap_or(&span.name);
                let stack = attr_str(&ev.attrs, "exception.stacktrace");
                let mut err_ev = json!({
                    "event_id": uuid::Uuid::new_v4().simple().to_string(),
                    "timestamp": (ev.time_ns as f64) / 1_000_000_000.0,
                    "level": "error",
                    "platform": span.platform,
                    "environment": span.environment,
                    "release": span.release,
                    "transaction": transaction_name_for_span(span),
                    "contexts": {
                        "trace": {
                            "trace_id": span.trace_id,
                            "span_id": span.span_id,
                            "op": sentry_op_for_span(span),
                        }
                    },
                    "tags": {
                        "service.name": span.service_name,
                        "otel.span": span.name,
                    },
                    "exception": {
                        "values": [{
                            "type": exc_type,
                            "value": exc_val,
                            "mechanism": { "type": "otel", "handled": true }
                        }]
                    }
                });
                if let Some(st) = stack {
                    err_ev["extra"] = json!({ "stacktrace": st });
                }
                error_events.push(err_ev);
            }
        }
    }
    error_events
}

pub fn assemble_transactions(spans: Vec<OtlpSpan>) -> Vec<ExtractedTransaction> {
    let mut by_trace: HashMap<String, Vec<OtlpSpan>> = HashMap::new();
    for span in spans {
        by_trace
            .entry(span.trace_id.clone())
            .or_default()
            .push(span);
    }

    let mut transactions = Vec::with_capacity(by_trace.len());
    for (trace_id, raw_group) in by_trace {
        let mut dedup: HashMap<String, usize> = HashMap::with_capacity(raw_group.len());
        let mut group: Vec<OtlpSpan> = Vec::with_capacity(raw_group.len());
        for span in raw_group {
            if let Some(&idx) = dedup.get(&span.span_id) {
                group[idx] = span;
            } else {
                dedup.insert(span.span_id.clone(), group.len());
                group.push(span);
            }
        }
        let span_ids: HashSet<&str> = group.iter().map(|s| s.span_id.as_str()).collect();
        // Choose a root span in priority: no parent_span_id (or external parent),
        // preferring SERVER/CONSUMER spans, falling back to earliest start time.
        let root_idx = group
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                s.parent_span_id.is_empty() || !span_ids.contains(s.parent_span_id.as_str())
            })
            .min_by_key(|(_, s)| {
                let kind_rank = match s.kind {
                    2 | 5 => 0u8,
                    _ => 1u8,
                };
                (kind_rank, s.start_ns)
            })
            .or_else(|| group.iter().enumerate().min_by_key(|(_, s)| s.start_ns))
            .map(|(idx, _)| idx)
            .unwrap_or(0);

        let root = group.swap_remove(root_idx);
        let min_start_ns = group
            .iter()
            .map(|s| s.start_ns)
            .fold(root.start_ns, u64::min);
        let max_end_ns = group.iter().map(|s| s.end_ns).fold(root.end_ns, u64::max);
        let tx_start_us = (root.start_ns.min(min_start_ns) / 1000) as i64;
        let tx_end_us = (root.end_ns.max(max_end_ns) / 1000) as i64;
        let duration_us = tx_end_us.saturating_sub(tx_start_us).max(0) as u64;
        let timestamp_ms = tx_end_us / 1000;

        let raw_tx_name = transaction_name_for_span(&root);
        let (base_tx_name, inline_seg) = dialect::split_inline_segment(&raw_tx_name);
        let op = sentry_op_for_span(&root);
        let raw_sample_rate = [
            "oxiscope.sample_rate",
            "sentry.sample_rate",
            "sampling.probability",
            "otel.sampling.probability",
        ]
        .into_iter()
        .find_map(|k| root.attrs.get(k).and_then(parse_json_f64))
        .or_else(|| parse_w3c_tracestate_sample_rate(&root.trace_state));
        let (sample_rate, sample_weight) = normalize_sample_rate(raw_sample_rate);
        let (handler_name, route_name) = extract_otlp_endpoint_names(&root, &group);
        let has_err = root.status_code == 2
            || group.iter().any(|s| s.status_code == 2)
            || attr_i64(&root.attrs, "http.response.status_code").is_some_and(|c| c >= 500);
        let status = if has_err { "internal_error" } else { "ok" }.to_owned();

        let child_ops: Vec<String> = group
            .iter()
            .take(MAX_SPANS_PER_TX)
            .map(child_op_for_span)
            .collect();
        let child_sources: Vec<Option<String>> = group
            .iter()
            .take(MAX_SPANS_PER_TX)
            .map(|s| extract_otel_source(&s.attrs))
            .collect();
        let child_stacks: Vec<Vec<String>> = group
            .iter()
            .take(MAX_SPANS_PER_TX)
            .map(|s| extract_otel_call_stack(&s.attrs))
            .collect();

        let promoted_name = promote_graphql_transaction_name(
            &base_tx_name,
            &op,
            attr_str(&root.attrs, "graphql.operation.name"),
            attr_str(&root.attrs, "graphql.document"),
            group
                .iter()
                .take(MAX_SPANS_PER_TX)
                .enumerate()
                .map(|(i, s)| {
                    (
                        child_ops[i].as_str(),
                        Some(s.name.as_str()),
                        attr_str(&s.attrs, "graphql.operation.name"),
                        attr_str(&s.attrs, "graphql.document"),
                    )
                }),
        );
        let tx_name: String = if promoted_name.starts_with("graphql:") {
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

        let metrics = compute_span_metrics(
            group
                .iter()
                .take(MAX_SPANS_PER_TX)
                .enumerate()
                .map(|(i, s)| SpanMetricInput {
                    op: child_ops[i].as_str(),
                    explicit_category: attr_str(&s.attrs, dialect::ATTR_CATEGORY),
                    description: Some(s.name.as_str()),
                    start_us: Some((s.start_ns / 1000) as i64),
                    end_us: Some((s.end_ns / 1000) as i64),
                    cached: s
                        .attrs
                        .get("cache.hit")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    sql_override: attr_str(&s.attrs, "db.query.text")
                        .or_else(|| attr_str(&s.attrs, "db.statement")),
                    db_system: db_system_attr(&s.attrs),
                    source_location: child_sources[i].clone(),
                    call_stack: child_stacks[i].clone(),
                    allocations: dialect::extract_allocations_from_hashmap(&s.attrs).unwrap_or(0),
                }),
            tx_start_us,
            tx_end_us,
            duration_us,
        );

        let explicit_seg = inline_seg.as_deref().or_else(|| {
            attr_str(&root.attrs, "oxiscope.segment").or_else(|| attr_str(&root.attrs, "segment"))
        });
        let content_type = attr_str(&root.attrs, "http.response.content_type")
            .or_else(|| attr_str(&root.attrs, "http.response.header.content-type"))
            .or_else(|| {
                group
                    .iter()
                    .find_map(|s| attr_str(&s.attrs, "http.response.content_type"))
            });
        let segment = infer_segment(
            explicit_seg,
            has_err,
            &tx_name,
            &op,
            content_type,
            metrics.view_us,
        );

        let event_id = uuid::Uuid::new_v4().simple().to_string();
        let mut sentry_spans = Vec::with_capacity(group.len().min(MAX_SPANS_PER_TX));
        for (i, s) in group.iter().take(MAX_SPANS_PER_TX).enumerate() {
            let desc = attr_str(&s.attrs, "db.query.text")
                .or_else(|| attr_str(&s.attrs, "db.statement"))
                .unwrap_or(&s.name);
            sentry_spans.push(json!({
                "span_id": s.span_id,
                "parent_span_id": if s.parent_span_id.is_empty() { Value::Null } else { json!(s.parent_span_id) },
                "trace_id": trace_id,
                "op": child_ops[i],
                "description": desc,
                "start_timestamp": (s.start_ns as f64) / 1_000_000_000.0,
                "timestamp": (s.end_ns as f64) / 1_000_000_000.0,
                "data": s.attrs,
            }));
        }

        let synthesized = json!({
            "event_id": event_id,
            "type": "transaction",
            "platform": root.platform,
            "transaction": tx_name,
            "environment": root.environment,
            "release": root.release,
            "start_timestamp": (tx_start_us as f64) / 1_000_000.0,
            "timestamp": (tx_end_us as f64) / 1_000_000.0,
            "tags": {
                "service.name": root.service_name,
                "ingest.protocol": "otlp",
                "oxiscope.segment": segment,
            },
            "contexts": {
                "trace": {
                    "trace_id": trace_id,
                    "span_id": root.span_id,
                    "op": op,
                    "status": status,
                }
            },
            "spans": sentry_spans,
        });

        transactions.push(ExtractedTransaction {
            event_id,
            trace_id: Some(trace_id),
            transaction_name: tx_name,
            handler_name,
            route_name,
            segment,
            environment: root.environment,
            release_name: root.release,
            platform: root.platform,
            op,
            status,
            is_error: has_err,
            timestamp_ms,
            duration_us,
            sample_rate,
            sample_weight,
            db_us: metrics.db_us,
            view_us: metrics.view_us,
            cache_us: metrics.cache_us,
            http_us: metrics.http_us,
            app_us: metrics.app_us,
            span_count: (group.len() + 1).min(u32::MAX as usize) as u32,
            allocations: dialect::extract_allocations_from_hashmap(&root.attrs)
                .unwrap_or(0)
                .max(metrics.span_allocations),
            allocations_approximate: dialect::extract_allocations_approximate_from_hashmap(
                &root.attrs,
            ),
            gc_us: dialect::extract_gc_us_from_hashmap(&root.attrs).unwrap_or(0),
            has_n_plus_one: metrics.has_n_plus_one,
            sql_groups: metrics.sql_groups,
            raw_payload: synthesized.to_string().into_bytes(),
        });
    }

    transactions
}

fn extract_resource_meta(
    attrs: &HashMap<String, Value>,
) -> (String, String, Option<String>, String) {
    let service_name = attr_str(attrs, "service.name")
        .unwrap_or("unknown_service")
        .chars()
        .take(120)
        .collect();
    let environment = attr_str(attrs, "deployment.environment.name")
        .or_else(|| attr_str(attrs, "deployment.environment"))
        .unwrap_or("production")
        .chars()
        .take(64)
        .collect();
    let release = attr_str(attrs, "service.version").map(|s| s.chars().take(128).collect());
    let platform = attr_str(attrs, "telemetry.sdk.language")
        .map(|s| match s.to_ascii_lowercase().as_str() {
            "nodejs" | "javascript" | "typescript" => "node".to_owned(),
            other => other.chars().take(32).collect(),
        })
        .unwrap_or_else(|| "otel".to_owned());
    (service_name, environment, release, platform)
}

pub fn parse_w3c_tracestate_sample_rate(trace_state: &str) -> Option<f64> {
    for entry in trace_state.split(',') {
        let trimmed = entry.trim();
        let Some((vendor, val)) = trimmed.split_once('=') else {
            continue;
        };
        if !vendor.trim().eq_ignore_ascii_case("ot") {
            continue;
        }
        let mut p_pow: Option<u32> = None;
        for part in val.split(';') {
            let sub = part.trim();
            if let Some(hex) = sub.strip_prefix("th:") {
                let hex = hex.trim();
                if !(1..=14).contains(&hex.len()) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    continue;
                }
                let mut padded = String::with_capacity(14);
                padded.push_str(hex);
                while padded.len() < 14 {
                    padded.push('0');
                }
                if let Ok(t) = u64::from_str_radix(&padded, 16) {
                    let denom = 1u64 << 56;
                    if t < denom {
                        return Some((denom - t) as f64 / denom as f64);
                    }
                }
            } else if let Some(p_str) = sub.strip_prefix("p:")
                && let Ok(p) = p_str.trim().parse::<u32>()
                && p <= 62
            {
                p_pow = Some(p);
            }
        }
        if let Some(p) = p_pow {
            return Some(2f64.powi(-(p as i32)));
        }
    }
    None
}

fn otlp_handler_from_attrs(attrs: &HashMap<String, Value>, platform: &str) -> Option<String> {
    if let Some(explicit) =
        attr_str(attrs, "oxiscope.handler").or_else(|| attr_str(attrs, "http.handler"))
    {
        return Some(explicit.to_owned());
    }
    if let Some(ns) = attr_str(attrs, "code.namespace")
        && let Some(func) =
            attr_str(attrs, "code.function").or_else(|| attr_str(attrs, "code.function.name"))
        && let Some(formatted) = format_code_handler(ns, func, platform)
    {
        return Some(formatted);
    }
    if let (Some(svc), Some(method)) = (
        attr_str(attrs, "rpc.service"),
        attr_str(attrs, "rpc.method"),
    ) {
        return Some(format!("{svc}/{method}"));
    }
    None
}

fn is_framework_handler_child(span: &OtlpSpan, root_span_id: &str) -> bool {
    if span.parent_span_id != root_span_id || span.kind == 3 {
        return false;
    }
    let op = child_op_for_span(span);
    !op.starts_with("db")
        && !op.starts_with("cache")
        && !op.starts_with("http.client")
        && db_system_attr(&span.attrs).is_none()
}

fn extract_otlp_endpoint_names(
    root: &OtlpSpan,
    group: &[OtlpSpan],
) -> (Option<String>, Option<String>) {
    let method = attr_str(&root.attrs, "http.request.method")
        .or_else(|| attr_str(&root.attrs, "http.method"));
    let direct_children: Vec<&OtlpSpan> = group
        .iter()
        .filter(|s| is_framework_handler_child(s, &root.span_id))
        .collect();

    let route_name = attr_str(&root.attrs, "http.route")
        .or_else(|| attr_str(&root.attrs, "url.template"))
        .or_else(|| {
            direct_children.iter().find_map(|c| {
                attr_str(&c.attrs, "http.route").or_else(|| attr_str(&c.attrs, "url.template"))
            })
        })
        .and_then(|r| format_http_route(method, r))
        .or_else(|| {
            if looks_like_http_route(&root.name) {
                if let Some((verb, rest)) = root.name.trim().split_once(' ') {
                    let rest = rest.trim_start();
                    if rest.contains(':') || rest.contains('{') {
                        format_http_route(Some(verb), rest)
                    } else {
                        normalize_url_path_template(rest)
                            .and_then(|tpl| format_http_route(Some(verb), &tpl))
                    }
                } else {
                    None
                }
            } else {
                None
            }
        })
        .or_else(|| {
            attr_str(&root.attrs, "url.path")
                .or_else(|| attr_str(&root.attrs, "http.target"))
                .and_then(normalize_url_path_template)
                .and_then(|tpl| format_http_route(method, &tpl))
        })
        .map(|s| s.chars().take(240).collect());

    let handler_name = otlp_handler_from_attrs(&root.attrs, &root.platform)
        .or_else(|| {
            direct_children
                .iter()
                .find_map(|c| otlp_handler_from_attrs(&c.attrs, &c.platform))
        })
        .or_else(|| {
            direct_children.iter().find_map(|c| {
                let n = c.name.trim();
                (n.contains("Controller#")
                    && !n.starts_with("ActionDispatch::")
                    && !n.starts_with("Rack::"))
                .then(|| n.to_owned())
            })
        })
        .or_else(|| {
            let trimmed = root.name.trim();
            (!trimmed.is_empty()
                && !trimmed.starts_with('/')
                && !looks_like_http_route(trimmed)
                && !is_low_cardinality_http_placeholder(trimmed))
            .then(|| trimmed.to_owned())
        })
        .map(|s| s.chars().take(240).collect());

    (handler_name, route_name)
}

fn transaction_name_for_span(span: &OtlpSpan) -> String {
    if let Some(route) = attr_str(&span.attrs, "http.route") {
        let method = attr_str(&span.attrs, "http.request.method")
            .or_else(|| attr_str(&span.attrs, "http.method"))
            .unwrap_or("");
        if method.is_empty() {
            return route.to_owned();
        }
        return format!("{method} {route}");
    }
    if let Some(target) =
        attr_str(&span.attrs, "url.path").or_else(|| attr_str(&span.attrs, "http.target"))
    {
        let method = attr_str(&span.attrs, "http.request.method")
            .or_else(|| attr_str(&span.attrs, "http.method"))
            .unwrap_or("");
        if method.is_empty() {
            return target.to_owned();
        }
        return format!("{method} {target}");
    }
    if span.name.trim().is_empty() {
        format!("otlp:{}", span.service_name)
    } else {
        span.name.clone()
    }
}

fn sentry_op_for_span(span: &OtlpSpan) -> String {
    if attr_str(&span.attrs, "http.request.method").is_some()
        || attr_str(&span.attrs, "http.method").is_some()
        || attr_str(&span.attrs, "http.route").is_some()
    {
        return match span.kind {
            3 => "http.client".to_owned(),
            _ => "http.server".to_owned(),
        };
    }
    if attr_str(&span.attrs, "messaging.system").is_some() || span.kind == 5 {
        return "queue.process".to_owned();
    }
    if attr_str(&span.attrs, "rpc.system").is_some() {
        return match span.kind {
            3 => "rpc.client".to_owned(),
            _ => "rpc.server".to_owned(),
        };
    }
    match span.kind {
        2 => "http.server".to_owned(),
        3 => "http.client".to_owned(),
        4 | 5 => "queue.process".to_owned(),
        _ => "default".to_owned(),
    }
}

fn db_system_attr(attrs: &HashMap<String, Value>) -> Option<&str> {
    attr_str(attrs, "db.system").or_else(|| attr_str(attrs, "db.system.name"))
}

fn child_op_for_span(span: &OtlpSpan) -> String {
    let db_system = db_system_attr(&span.attrs);
    let has_db_attr = db_system.is_some()
        || attr_str(&span.attrs, "db.query.text").is_some()
        || attr_str(&span.attrs, "db.statement").is_some();
    let has_cache_attr = attr_str(&span.attrs, "cache.operation").is_some();
    let is_http_client = span.kind == 3
        && (attr_str(&span.attrs, "http.request.method").is_some()
            || attr_str(&span.attrs, "http.method").is_some()
            || attr_str(&span.attrs, "url.full").is_some());
    dialect::infer_otel_child_op(
        attr_str(&span.attrs, "sentry.op"),
        attr_str(&span.attrs, dialect::ATTR_CATEGORY),
        has_db_attr,
        db_system,
        has_cache_attr,
        is_http_client,
        &span.name,
    )
}

fn extract_otel_source(attrs: &HashMap<String, Value>) -> Option<String> {
    let file = attr_str(attrs, "code.filepath")?;
    let mut out = file.to_owned();
    if let Some(line) = attr_i64(attrs, "code.lineno") {
        out.push(':');
        out.push_str(&line.to_string());
    }
    if let Some(func) = attr_str(attrs, "code.function") {
        out.push_str(" in ");
        out.push_str(func);
    }
    Some(out.chars().take(200).collect())
}

fn extract_otel_call_stack(attrs: &HashMap<String, Value>) -> Vec<String> {
    let mut frames = Vec::new();
    if let Some(raw) = attrs.get("code.stacktrace") {
        crate::apm::push_call_stack_value(raw, &mut frames);
    } else if let Some(raw) = attrs.get("call_stack") {
        crate::apm::push_call_stack_value(raw, &mut frames);
    }
    if frames.is_empty()
        && let Some(src) = extract_otel_source(attrs)
    {
        frames.push(src);
    }
    frames
}

fn attr_str<'a>(attrs: &'a HashMap<String, Value>, key: &str) -> Option<&'a str> {
    attrs
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn attr_i64(attrs: &HashMap<String, Value>, key: &str) -> Option<i64> {
    attrs.get(key).and_then(|v| match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    })
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn clean_hex_id(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_hexdigit())
        .collect::<String>()
        .to_ascii_lowercase()
}

fn kvs_to_map(kvs: Vec<wire::KeyValue>) -> HashMap<String, Value> {
    let mut map = HashMap::with_capacity(kvs.len());
    for kv in kvs {
        if let Some(val) = kv.value.and_then(any_to_json) {
            map.insert(kv.key, val);
        }
    }
    map
}

fn any_to_json(any: wire::AnyValue) -> Option<Value> {
    use wire::any_value::Value as W;
    match any.value? {
        W::StringValue(s) => Some(Value::String(s)),
        W::BoolValue(b) => Some(Value::Bool(b)),
        W::IntValue(i) => Some(json!(i)),
        W::DoubleValue(d) => Some(json!(d)),
        W::ArrayValue(arr) => Some(Value::Array(
            arr.values.into_iter().filter_map(any_to_json).collect(),
        )),
        W::KvlistValue(list) => {
            let mut m = Map::new();
            for kv in list.values {
                if let Some(v) = kv.value.and_then(any_to_json) {
                    m.insert(kv.key, v);
                }
            }
            Some(Value::Object(m))
        }
        W::BytesValue(b) => Some(Value::String(hex_lower(&b))),
    }
}

fn json_kvs_to_map(kvs: Vec<json_wire::KeyValue>) -> HashMap<String, Value> {
    let mut map = HashMap::with_capacity(kvs.len());
    for kv in kvs {
        if let Some(val) = kv.value.and_then(json_any_to_value) {
            map.insert(kv.key, val);
        }
    }
    map
}

fn json_any_to_value(any: json_wire::AnyValue) -> Option<Value> {
    if let Some(s) = any.string_value {
        return Some(Value::String(s));
    }
    if let Some(b) = any.bool_value {
        return Some(Value::Bool(b));
    }
    if let Some(i) = any.int_value {
        return match i {
            Value::String(s) => s
                .parse::<i64>()
                .ok()
                .map(|n| json!(n))
                .or(Some(Value::String(s))),
            other => Some(other),
        };
    }
    if let Some(d) = any.double_value {
        return Some(json!(d));
    }
    if let Some(arr) = any.array_value {
        return Some(Value::Array(
            arr.values
                .into_iter()
                .filter_map(json_any_to_value)
                .collect(),
        ));
    }
    if let Some(list) = any.kvlist_value {
        let mut m = Map::new();
        for kv in list.values {
            if let Some(v) = kv.value.and_then(json_any_to_value) {
                m.insert(kv.key, v);
            }
        }
        return Some(Value::Object(m));
    }
    any.bytes_value.map(Value::String)
}

mod wire {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportTraceServiceRequest {
        #[prost(message, repeated, tag = "1")]
        pub resource_spans: Vec<ResourceSpans>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportLogsServiceRequest {
        #[prost(message, repeated, tag = "1")]
        pub resource_logs: Vec<ResourceLogs>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportLogsServiceResponse {
        #[prost(message, optional, tag = "1")]
        pub partial_success: Option<ExportLogsPartialSuccess>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportLogsPartialSuccess {
        #[prost(int64, tag = "1")]
        pub rejected_log_records: i64,
        #[prost(string, tag = "2")]
        pub error_message: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ResourceLogs {
        #[prost(message, optional, tag = "1")]
        pub resource: Option<Resource>,
        #[prost(message, repeated, tag = "2")]
        pub scope_logs: Vec<ScopeLogs>,
        #[prost(string, tag = "3")]
        pub schema_url: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ScopeLogs {
        #[prost(message, optional, tag = "1")]
        pub scope: Option<InstrumentationScope>,
        #[prost(message, repeated, tag = "2")]
        pub log_records: Vec<LogRecord>,
        #[prost(string, tag = "3")]
        pub schema_url: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct LogRecord {
        #[prost(fixed64, tag = "1")]
        pub time_unix_nano: u64,
        #[prost(int32, tag = "2")]
        pub severity_number: i32,
        #[prost(string, tag = "3")]
        pub severity_text: String,
        #[prost(message, optional, tag = "5")]
        pub body: Option<AnyValue>,
        #[prost(message, repeated, tag = "6")]
        pub attributes: Vec<KeyValue>,
        #[prost(uint32, tag = "7")]
        pub dropped_attributes_count: u32,
        #[prost(fixed32, tag = "8")]
        pub flags: u32,
        #[prost(bytes = "vec", tag = "9")]
        pub trace_id: Vec<u8>,
        #[prost(bytes = "vec", tag = "10")]
        pub span_id: Vec<u8>,
        #[prost(fixed64, tag = "11")]
        pub observed_time_unix_nano: u64,
        #[prost(string, tag = "12")]
        pub event_name: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportTraceServiceResponse {
        #[prost(message, optional, tag = "1")]
        pub partial_success: Option<ExportTracePartialSuccess>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportTracePartialSuccess {
        #[prost(int64, tag = "1")]
        pub rejected_spans: i64,
        #[prost(string, tag = "2")]
        pub error_message: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ResourceSpans {
        #[prost(message, optional, tag = "1")]
        pub resource: Option<Resource>,
        #[prost(message, repeated, tag = "2")]
        pub scope_spans: Vec<ScopeSpans>,
        #[prost(string, tag = "3")]
        pub schema_url: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Resource {
        #[prost(message, repeated, tag = "1")]
        pub attributes: Vec<KeyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ScopeSpans {
        #[prost(message, optional, tag = "1")]
        pub scope: Option<InstrumentationScope>,
        #[prost(message, repeated, tag = "2")]
        pub spans: Vec<Span>,
        #[prost(string, tag = "3")]
        pub schema_url: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct InstrumentationScope {
        #[prost(string, tag = "1")]
        pub name: String,
        #[prost(string, tag = "2")]
        pub version: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Span {
        #[prost(bytes = "vec", tag = "1")]
        pub trace_id: Vec<u8>,
        #[prost(bytes = "vec", tag = "2")]
        pub span_id: Vec<u8>,
        #[prost(string, tag = "3")]
        pub trace_state: String,
        #[prost(bytes = "vec", tag = "4")]
        pub parent_span_id: Vec<u8>,
        #[prost(string, tag = "5")]
        pub name: String,
        #[prost(int32, tag = "6")]
        pub kind: i32,
        #[prost(fixed64, tag = "7")]
        pub start_time_unix_nano: u64,
        #[prost(fixed64, tag = "8")]
        pub end_time_unix_nano: u64,
        #[prost(message, repeated, tag = "9")]
        pub attributes: Vec<KeyValue>,
        #[prost(message, repeated, tag = "11")]
        pub events: Vec<Event>,
        #[prost(message, optional, tag = "15")]
        pub status: Option<Status>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Event {
        #[prost(fixed64, tag = "1")]
        pub time_unix_nano: u64,
        #[prost(string, tag = "2")]
        pub name: String,
        #[prost(message, repeated, tag = "3")]
        pub attributes: Vec<KeyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    #[allow(dead_code)]
    pub struct Status {
        #[prost(string, tag = "2")]
        pub message: String,
        #[prost(int32, tag = "3")]
        pub code: i32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct KeyValue {
        #[prost(string, tag = "1")]
        pub key: String,
        #[prost(message, optional, tag = "2")]
        pub value: Option<AnyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct AnyValue {
        #[prost(oneof = "any_value::Value", tags = "1, 2, 3, 4, 5, 6, 7")]
        pub value: Option<any_value::Value>,
    }

    #[allow(clippy::enum_variant_names)]
    pub mod any_value {
        #[derive(Clone, PartialEq, prost::Oneof)]
        pub enum Value {
            #[prost(string, tag = "1")]
            StringValue(String),
            #[prost(bool, tag = "2")]
            BoolValue(bool),
            #[prost(int64, tag = "3")]
            IntValue(i64),
            #[prost(double, tag = "4")]
            DoubleValue(f64),
            #[prost(message, tag = "5")]
            ArrayValue(super::ArrayValue),
            #[prost(message, tag = "6")]
            KvlistValue(super::KeyValueList),
            #[prost(bytes, tag = "7")]
            BytesValue(Vec<u8>),
        }
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ArrayValue {
        #[prost(message, repeated, tag = "1")]
        pub values: Vec<AnyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct KeyValueList {
        #[prost(message, repeated, tag = "1")]
        pub values: Vec<KeyValue>,
    }
}

mod json_wire {
    use super::*;

    #[derive(Deserialize)]
    pub struct ExportTraceServiceRequest {
        #[serde(default, alias = "resourceSpans", alias = "resource_spans")]
        pub resource_spans: Vec<ResourceSpans>,
    }

    #[derive(Deserialize)]
    pub struct ExportLogsServiceRequest {
        #[serde(default, alias = "resourceLogs", alias = "resource_logs")]
        pub resource_logs: Vec<ResourceLogs>,
    }

    #[derive(Deserialize)]
    pub struct ResourceLogs {
        pub resource: Option<Resource>,
        #[serde(default, alias = "scopeLogs", alias = "scope_logs")]
        pub scope_logs: Vec<ScopeLogs>,
    }

    #[derive(Deserialize)]
    pub struct ScopeLogs {
        #[serde(default, alias = "logRecords", alias = "log_records")]
        pub log_records: Vec<LogRecord>,
    }

    #[derive(Deserialize)]
    pub struct LogRecord {
        #[serde(alias = "timeUnixNano")]
        pub time_unix_nano: Option<NanoTime>,
        #[serde(alias = "observedTimeUnixNano")]
        pub observed_time_unix_nano: Option<NanoTime>,
        #[serde(alias = "severityNumber")]
        pub severity_number: Option<SeverityNumberVal>,
        #[serde(alias = "severityText")]
        pub severity_text: Option<String>,
        pub body: Option<AnyValue>,
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
        #[serde(alias = "traceId")]
        pub trace_id: Option<String>,
        #[serde(alias = "spanId")]
        pub span_id: Option<String>,
    }

    pub struct SeverityNumberVal(pub i32);
    impl<'de> Deserialize<'de> for SeverityNumberVal {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let v = Value::deserialize(deserializer)?;
            let code = match v {
                Value::Number(n) => n.as_i64().unwrap_or(0) as i32,
                Value::String(s) => match s.as_str() {
                    s if s.contains("TRACE") => 1,
                    s if s.contains("DEBUG") => 5,
                    s if s.contains("INFO") => 9,
                    s if s.contains("WARN") => 13,
                    s if s.contains("ERROR") => 17,
                    s if s.contains("FATAL") => 21,
                    other => other.parse::<i32>().unwrap_or(0),
                },
                _ => 0,
            };
            Ok(SeverityNumberVal(code))
        }
    }

    #[derive(Deserialize)]
    pub struct ResourceSpans {
        pub resource: Option<Resource>,
        #[serde(default, alias = "scopeSpans", alias = "scope_spans")]
        pub scope_spans: Vec<ScopeSpans>,
    }

    #[derive(Deserialize)]
    pub struct Resource {
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
    }

    #[derive(Deserialize)]
    pub struct ScopeSpans {
        #[serde(default)]
        pub spans: Vec<Span>,
    }

    #[derive(Deserialize)]
    pub struct Span {
        #[serde(alias = "traceId")]
        pub trace_id: Option<String>,
        #[serde(alias = "spanId")]
        pub span_id: Option<String>,
        #[serde(default, alias = "traceState")]
        pub trace_state: Option<String>,
        #[serde(alias = "parentSpanId")]
        pub parent_span_id: Option<String>,
        pub name: Option<String>,
        pub kind: Option<SpanKindVal>,
        #[serde(alias = "startTimeUnixNano")]
        pub start_time_unix_nano: Option<NanoTime>,
        #[serde(alias = "endTimeUnixNano")]
        pub end_time_unix_nano: Option<NanoTime>,
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
        #[serde(default)]
        pub events: Vec<Event>,
        pub status: Option<Status>,
    }

    #[derive(Deserialize)]
    pub struct Event {
        #[serde(alias = "timeUnixNano")]
        pub time_unix_nano: Option<NanoTime>,
        pub name: Option<String>,
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
    }

    #[derive(Deserialize)]
    #[allow(dead_code)]
    pub struct Status {
        pub message: Option<String>,
        pub code: Option<StatusCodeVal>,
    }

    #[derive(Deserialize)]
    pub struct KeyValue {
        pub key: String,
        pub value: Option<AnyValue>,
    }

    #[derive(Deserialize)]
    pub struct AnyValue {
        #[serde(alias = "stringValue")]
        pub string_value: Option<String>,
        #[serde(alias = "boolValue")]
        pub bool_value: Option<bool>,
        #[serde(alias = "intValue")]
        pub int_value: Option<Value>,
        #[serde(alias = "doubleValue")]
        pub double_value: Option<f64>,
        #[serde(alias = "arrayValue")]
        pub array_value: Option<ArrayValue>,
        #[serde(alias = "kvlistValue")]
        pub kvlist_value: Option<KeyValueList>,
        #[serde(alias = "bytesValue")]
        pub bytes_value: Option<String>,
    }

    #[derive(Deserialize)]
    pub struct ArrayValue {
        #[serde(default)]
        pub values: Vec<AnyValue>,
    }

    #[derive(Deserialize)]
    pub struct KeyValueList {
        #[serde(default)]
        pub values: Vec<KeyValue>,
    }

    pub struct NanoTime(pub u64);
    impl<'de> Deserialize<'de> for NanoTime {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> serde::de::Visitor<'de> for V {
                type Value = NanoTime;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("u64 or decimal string nanoseconds")
                }
                fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                    Ok(NanoTime(v))
                }
                fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                    Ok(NanoTime(v.max(0) as u64))
                }
                fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                    v.parse::<u64>().map(NanoTime).map_err(E::custom)
                }
            }
            deserializer.deserialize_any(V)
        }
    }

    pub struct SpanKindVal(pub i32);
    impl<'de> Deserialize<'de> for SpanKindVal {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let v = Value::deserialize(deserializer)?;
            let code = match v {
                Value::Number(n) => n.as_i64().unwrap_or(0) as i32,
                Value::String(s) => match s.as_str() {
                    "SPAN_KIND_INTERNAL" => 1,
                    "SPAN_KIND_SERVER" => 2,
                    "SPAN_KIND_CLIENT" => 3,
                    "SPAN_KIND_PRODUCER" => 4,
                    "SPAN_KIND_CONSUMER" => 5,
                    _ => 0,
                },
                _ => 0,
            };
            Ok(SpanKindVal(code))
        }
    }

    pub struct StatusCodeVal(pub i32);
    impl<'de> Deserialize<'de> for StatusCodeVal {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let v = Value::deserialize(deserializer)?;
            let code = match v {
                Value::Number(n) => n.as_i64().unwrap_or(0) as i32,
                Value::String(s) => match s.as_str() {
                    "STATUS_CODE_OK" => 1,
                    "STATUS_CODE_ERROR" => 2,
                    _ => 0,
                },
                _ => 0,
            };
            Ok(StatusCodeVal(code))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kv_str(k: &str, v: &str) -> wire::KeyValue {
        wire::KeyValue {
            key: k.into(),
            value: Some(wire::AnyValue {
                value: Some(wire::any_value::Value::StringValue(v.into())),
            }),
        }
    }

    #[test]
    fn decodes_protobuf_otlp_trace_n1_and_exception_event() {
        let trace_id = vec![0xaa; 16];
        let root_span_id = vec![0x01; 8];
        let base_ns = 1_764_974_880_000_000_000u64;

        let mut spans = vec![wire::Span {
            trace_id: trace_id.clone(),
            span_id: root_span_id.clone(),
            trace_state: String::new(),
            parent_span_id: vec![],
            name: "GET /api/orders".into(),
            kind: 2,
            start_time_unix_nano: base_ns,
            end_time_unix_nano: base_ns + 120_000_000,
            attributes: vec![
                kv_str("http.request.method", "GET"),
                kv_str("http.route", "/api/orders"),
            ],
            events: vec![wire::Event {
                time_unix_nano: base_ns + 90_000_000,
                name: "exception".into(),
                attributes: vec![
                    kv_str("exception.type", "NextOrderError"),
                    kv_str("exception.message", "inventory lookup failed"),
                ],
            }],
            status: Some(wire::Status {
                message: "boom".into(),
                code: 2,
            }),
        }];

        for i in 0..6u64 {
            spans.push(wire::Span {
                trace_id: trace_id.clone(),
                span_id: vec![0x10 + i as u8; 8],
                trace_state: String::new(),
                parent_span_id: root_span_id.clone(),
                name: "SELECT items".into(),
                kind: 3,
                start_time_unix_nano: base_ns + 10_000_000 + i * 5_000_000,
                end_time_unix_nano: base_ns + 12_000_000 + i * 5_000_000,
                attributes: vec![
                    kv_str("db.system", "postgresql"),
                    kv_str(
                        "db.query.text",
                        &format!("SELECT * FROM items WHERE id = {i}"),
                    ),
                    kv_str("code.filepath", "app/api/orders/route.ts"),
                ],
                events: vec![],
                status: None,
            });
        }

        let req = wire::ExportTraceServiceRequest {
            resource_spans: vec![wire::ResourceSpans {
                resource: Some(wire::Resource {
                    attributes: vec![
                        kv_str("service.name", "nextjs-web"),
                        kv_str("telemetry.sdk.language", "nodejs"),
                        kv_str("deployment.environment.name", "production"),
                        kv_str("service.version", "nextjs-web@2.1.0"),
                    ],
                }),
                scope_spans: vec![wire::ScopeSpans {
                    scope: None,
                    spans,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let bytes = req.encode_to_vec();
        let decoded = decode_otlp_traces(&bytes, "", "application/x-protobuf").unwrap();
        assert_eq!(decoded.span_count, 7);
        assert_eq!(decoded.transactions.len(), 1);
        let tx = &decoded.transactions[0];
        assert_eq!(tx.transaction_name, "GET /api/orders");
        assert_eq!(tx.platform, "node");
        assert_eq!(tx.release_name.as_deref(), Some("nextjs-web@2.1.0"));
        assert!(tx.is_error);
        assert!(tx.has_n_plus_one);
        assert_eq!(tx.db_us, 12_000);
        assert_eq!(tx.app_us, 108_000);
        assert_eq!(decoded.events.len(), 1);
        assert_eq!(
            decoded.events[0]["exception"]["values"][0]["type"],
            "NextOrderError"
        );
        assert_eq!(
            decoded.events[0]["contexts"]["trace"]["trace_id"],
            hex_lower(&trace_id)
        );
        assert!(encode_otlp_response_proto(0).is_empty());
        assert!(!encode_otlp_response_proto(1).is_empty());
    }

    #[test]
    fn decodes_json_otlp_trace_and_rejects_bad_payloads() {
        let payload = serde_json::json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "edge-worker"}},
                        {"key": "telemetry.sdk.language", "value": {"stringValue": "javascript"}},
                        {"key": "deployment.environment.name", "value": {"stringValue": "staging"}}
                    ]
                },
                "scopeSpans": [{
                    "spans": [
                        {
                            "traceId": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                            "spanId": "1111111111111111",
                            "name": "GET /api/ping",
                            "kind": "SPAN_KIND_SERVER",
                            "startTimeUnixNano": "1764974880000000000",
                            "endTimeUnixNano": "1764974880100000000",
                            "attributes": [
                                {"key": "http.method", "value": {"stringValue": "GET"}},
                                {"key": "http.response.status_code", "value": {"intValue": "200"}},
                                {"key": "custom.flag", "value": {"boolValue": true}},
                                {"key": "custom.ratio", "value": {"doubleValue": 0.5}},
                                {"key": "custom.tags", "value": {"arrayValue": {"values": [{"stringValue": "a"}]}}},
                                {"key": "custom.meta", "value": {"kvlistValue": {"values": [{"key": "k", "value": {"stringValue": "v"}}]}}},
                                {"key": "custom.raw", "value": {"bytesValue": "deadbeef"}}
                            ],
                            "status": {"code": "STATUS_CODE_OK"}
                        },
                        {
                            "traceId": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                            "spanId": "2222222222222222",
                            "parentSpanId": "1111111111111111",
                            "name": "cache.fetch",
                            "kind": 1,
                            "startTimeUnixNano": 1764974880010000000u64,
                            "endTimeUnixNano": 1764974880020000000u64,
                            "attributes": [{"key": "cache.operation", "value": {"stringValue": "get"}}]
                        },
                        {
                            "traceId": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                            "spanId": "3333333333333333",
                            "parentSpanId": "1111111111111111",
                            "name": "fetch upstream",
                            "kind": "SPAN_KIND_CLIENT",
                            "startTimeUnixNano": "1764974880025000000",
                            "endTimeUnixNano": "1764974880050000000",
                            "attributes": [{"key": "http.request.method", "value": {"stringValue": "POST"}}]
                        },
                        {
                            "traceId": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                            "spanId": "4444444444444444",
                            "parentSpanId": "1111111111111111",
                            "name": "rsc.render HomePage",
                            "kind": 1,
                            "startTimeUnixNano": "1764974880060000000",
                            "endTimeUnixNano": "1764974880075000000"
                        }
                    ]
                }]
            }]
        });
        let decoded =
            decode_otlp_traces(payload.to_string().as_bytes(), "", "application/json").unwrap();
        assert_eq!(decoded.transactions.len(), 1);
        let tx = &decoded.transactions[0];
        assert_eq!(tx.platform, "node");
        assert_eq!(tx.environment, "staging");
        assert_eq!(tx.duration_us, 100_000);
        assert_eq!(tx.cache_us, 10_000);
        assert_eq!(tx.http_us, 25_000);
        assert_eq!(tx.view_us, 15_000);
        assert_eq!(tx.app_us, 50_000);
        assert!(decode_otlp_traces(b"{bad", "", "application/json").is_err());
        assert!(decode_otlp_traces(b"\xff\xff\xff", "", "application/x-protobuf").is_err());

        let proto_extra = wire::ExportTraceServiceRequest {
            resource_spans: vec![wire::ResourceSpans {
                resource: None,
                scope_spans: vec![wire::ScopeSpans {
                    scope: None,
                    spans: vec![wire::Span {
                        trace_id: vec![0xcc; 16],
                        span_id: vec![0x01; 8],
                        trace_state: String::new(),
                        parent_span_id: vec![],
                        name: "process payment".into(),
                        kind: 5,
                        start_time_unix_nano: 1_764_974_880_000_000_000,
                        end_time_unix_nano: 1_764_974_880_030_000_000,
                        attributes: vec![
                            kv_str("messaging.system", "sidekiq"),
                            wire::KeyValue {
                                key: "b".into(),
                                value: Some(wire::AnyValue {
                                    value: Some(wire::any_value::Value::BoolValue(true)),
                                }),
                            },
                            wire::KeyValue {
                                key: "i".into(),
                                value: Some(wire::AnyValue {
                                    value: Some(wire::any_value::Value::IntValue(7)),
                                }),
                            },
                            wire::KeyValue {
                                key: "d".into(),
                                value: Some(wire::AnyValue {
                                    value: Some(wire::any_value::Value::DoubleValue(1.5)),
                                }),
                            },
                            wire::KeyValue {
                                key: "r".into(),
                                value: Some(wire::AnyValue {
                                    value: Some(wire::any_value::Value::BytesValue(vec![0xab])),
                                }),
                            },
                            wire::KeyValue {
                                key: "a".into(),
                                value: Some(wire::AnyValue {
                                    value: Some(wire::any_value::Value::ArrayValue(
                                        wire::ArrayValue {
                                            values: vec![wire::AnyValue {
                                                value: Some(wire::any_value::Value::IntValue(1)),
                                            }],
                                        },
                                    )),
                                }),
                            },
                            wire::KeyValue {
                                key: "m".into(),
                                value: Some(wire::AnyValue {
                                    value: Some(wire::any_value::Value::KvlistValue(
                                        wire::KeyValueList {
                                            values: vec![kv_str("x", "y")],
                                        },
                                    )),
                                }),
                            },
                        ],
                        events: vec![wire::Event {
                            time_unix_nano: 1_764_974_880_020_000_000,
                            name: "exception".into(),
                            attributes: vec![kv_str("exception.stacktrace", "worker.rb:10")],
                        }],
                        status: None,
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let dec2 =
            decode_otlp_traces(&proto_extra.encode_to_vec(), "", "application/x-protobuf").unwrap();
        assert_eq!(dec2.transactions[0].op, "queue.process");
        assert_eq!(dec2.events[0]["extra"]["stacktrace"], "worker.rb:10");
    }

    #[test]
    fn decodes_protobuf_and_json_otlp_logs_with_trace_correlation() {
        let trace_bytes = [0xab; 16];
        let proto = encode_sample_otlp_logs_proto(
            "nextjs-web",
            &trace_bytes,
            1_764_974_880_000_000_000,
            "Payment gateway timed out after 302ms on attempt 3",
            17,
            "ERROR",
        );
        let logs = decode_otlp_logs(&proto, "", "application/x-protobuf").unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].level, "error");
        assert_eq!(logs[0].severity_number, 17);
        assert_eq!(logs[0].service_name, "nextjs-web");
        assert_eq!(
            logs[0].trace_id.as_deref(),
            Some("abababababababababababababababab")
        );
        assert!(
            logs[0]
                .pattern_template
                .contains("after <DUR> on attempt <NUM>")
        );
        assert!(encode_otlp_logs_response_proto(0).is_empty());
        assert!(!encode_otlp_logs_response_proto(2).is_empty());

        let json_logs = serde_json::json!({
            "resourceLogs": [{
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "rails-shop"}},
                        {"key": "deployment.environment.name", "value": {"stringValue": "staging"}}
                    ]
                },
                "scopeLogs": [{
                    "logRecords": [{
                        "observedTimeUnixNano": "1764974880500000000",
                        "severityNumber": "SEVERITY_NUMBER_WARN",
                        "body": {"stringValue": "Retrying job 42"},
                        "traceId": "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd",
                        "spanId": "1234567890abcdef"
                    }]
                }]
            }]
        });
        let dec =
            decode_otlp_logs(json_logs.to_string().as_bytes(), "", "application/json").unwrap();
        assert_eq!(dec.len(), 1);
        assert_eq!(dec[0].level, "warn");
        assert_eq!(dec[0].environment, "staging");
        assert_eq!(
            dec[0].trace_id.as_deref(),
            Some("cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd")
        );
        assert!(decode_otlp_logs(b"{bad", "", "application/json").is_err());
        assert!(decode_otlp_logs(b"\xff\xff\xff", "", "application/x-protobuf").is_err());
    }

    #[test]
    fn promotes_otlp_graphql_operations_and_infers_segments() {
        let json_trace = serde_json::json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "nextjs-web"}},
                        {"key": "telemetry.sdk.language", "value": {"stringValue": "nodejs"}}
                    ]
                },
                "scopeSpans": [{
                    "spans": [
                        {
                            "traceId": "11112222333344445555666677778888",
                            "spanId": "1111111111111111",
                            "name": "POST /graphql",
                            "kind": "SPAN_KIND_SERVER",
                            "startTimeUnixNano": "1764974880000000000",
                            "endTimeUnixNano": "1764974880050000000",
                            "attributes": [
                                {"key": "http.request.method", "value": {"stringValue": "POST"}},
                                {"key": "url.path", "value": {"stringValue": "/graphql"}},
                                {"key": "graphql.operation.name", "value": {"stringValue": "GetCatalog"}},
                                {"key": "oxiscope.allocations", "value": {"intValue": "2400"}}
                            ]
                        }
                    ]
                }]
            }]
        });
        let decoded =
            decode_otlp_traces(json_trace.to_string().as_bytes(), "", "application/json").unwrap();
        assert_eq!(decoded.transactions.len(), 1);
        assert_eq!(
            decoded.transactions[0].transaction_name,
            "graphql:GetCatalog"
        );
        assert_eq!(decoded.transactions[0].segment, "json");
        assert_eq!(decoded.transactions[0].allocations, 2400);
    }

    #[test]
    fn non_sql_datastores_are_excluded_from_sql_n_plus_one() {
        let mut redis_spans = Vec::new();
        for idx in 0..8 {
            redis_spans.push(serde_json::json!({
                "traceId": "99990000111122223333444455556666",
                "spanId": format!("22222222222222{:02}", idx + 1),
                "parentSpanId": "1111111111111111",
                "name": "GET session",
                "kind": 3,
                "startTimeUnixNano": (1_764_974_880_000_000_000u64 + idx * 1_000_000).to_string(),
                "endTimeUnixNano": (1_764_974_880_000_500_000u64 + idx * 1_000_000).to_string(),
                "attributes": [
                    {"key": "db.system", "value": {"stringValue": "redis"}},
                    {"key": "db.statement", "value": {"stringValue": "GET session:42"}}
                ]
            }));
        }
        redis_spans.push(serde_json::json!({
            "traceId": "99990000111122223333444455556666",
            "spanId": "3333333333333301",
            "parentSpanId": "1111111111111111",
            "name": "find users",
            "kind": 3,
            "startTimeUnixNano": "1764974880020000000",
            "endTimeUnixNano": "1764974880022000000",
            "attributes": [
                {"key": "db.system.name", "value": {"stringValue": "mongodb"}},
                {"key": "db.query.text", "value": {"stringValue": "{\"find\":\"users\"}"}}
            ]
        }));
        redis_spans.insert(
            0,
            serde_json::json!({
                "traceId": "99990000111122223333444455556666",
                "spanId": "1111111111111111",
                "name": "GET /api/session",
                "kind": 2,
                "startTimeUnixNano": "1764974880000000000",
                "endTimeUnixNano": "1764974880030000000",
                "attributes": [
                    {"key": "http.request.method", "value": {"stringValue": "GET"}},
                    {"key": "http.route", "value": {"stringValue": "/api/session"}}
                ]
            }),
        );
        let payload = serde_json::json!({
            "resourceSpans": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "api"}}]},
                "scopeSpans": [{"spans": redis_spans}]
            }]
        });
        let decoded =
            decode_otlp_traces(payload.to_string().as_bytes(), "", "application/json").unwrap();
        assert_eq!(decoded.transactions.len(), 1);
        let tx = &decoded.transactions[0];
        assert!(tx.db_us > 0);
        assert!(!tx.has_n_plus_one);
        assert!(tx.sql_groups.is_empty());
        let stored: Value = serde_json::from_slice(&tx.raw_payload).unwrap();
        let ops: Vec<&str> = stored["spans"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["op"].as_str())
            .collect();
        assert!(ops.contains(&"db.redis"));
        assert!(ops.contains(&"db.mongodb"));
    }

    #[test]
    fn parses_w3c_tracestate_sample_rate_and_dual_endpoint_names() {
        assert_eq!(parse_w3c_tracestate_sample_rate("ot=th:0"), Some(1.0));
        assert!((parse_w3c_tracestate_sample_rate("ot=th:8").unwrap() - 0.5).abs() < 1e-9);
        assert!(
            (parse_w3c_tracestate_sample_rate("vendor=1,ot=p:4;th:c").unwrap() - 0.25).abs() < 1e-9
        );
        assert!((parse_w3c_tracestate_sample_rate("ot=p:3").unwrap() - 0.125).abs() < 1e-9);

        let payload = serde_json::json!({
            "resourceSpans": [{
                "resource": {"attributes": [
                    {"key": "service.name", "value": {"stringValue": "rails-api"}},
                    {"key": "telemetry.sdk.language", "value": {"stringValue": "ruby"}}
                ]},
                "scopeSpans": [{
                    "spans": [
                        {
                            "traceId": "aa11bb22cc33dd44ee55ff6677889900",
                            "spanId": "1111111111111111",
                            "traceState": "ot=th:c",
                            "name": "GET /orders/:id",
                            "kind": "SPAN_KIND_SERVER",
                            "startTimeUnixNano": "1764974880000000000",
                            "endTimeUnixNano": "1764974880040000000",
                            "attributes": [
                                {"key": "http.request.method", "value": {"stringValue": "GET"}},
                                {"key": "http.route", "value": {"stringValue": "/orders/:id"}}
                            ]
                        },
                        {
                            "traceId": "aa11bb22cc33dd44ee55ff6677889900",
                            "spanId": "2222222222222222",
                            "parentSpanId": "1111111111111111",
                            "name": "OrdersController#show",
                            "kind": "SPAN_KIND_INTERNAL",
                            "startTimeUnixNano": "1764974880005000000",
                            "endTimeUnixNano": "1764974880035000000",
                            "attributes": [
                                {"key": "code.namespace", "value": {"stringValue": "OrdersController"}},
                                {"key": "code.function", "value": {"stringValue": "show"}}
                            ]
                        }
                    ]
                }]
            }]
        });
        let decoded =
            decode_otlp_traces(payload.to_string().as_bytes(), "", "application/json").unwrap();
        assert_eq!(decoded.transactions.len(), 1);
        let mut tx = decoded.transactions.into_iter().next().unwrap();
        assert!((tx.sample_rate - 0.25).abs() < 1e-9);
        assert!((tx.sample_weight - 4.0).abs() < 1e-6);
        assert_eq!(tx.handler_name.as_deref(), Some("OrdersController#show"));
        assert_eq!(tx.route_name.as_deref(), Some("GET /orders/:id"));
        assert_eq!(tx.transaction_name, "OrdersController#show");

        tx.apply_endpoint_naming(crate::EndpointNaming::Route);
        assert_eq!(tx.transaction_name, "GET /orders/:id");
    }
}
