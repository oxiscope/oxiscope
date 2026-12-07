//! Bounded Sentry envelope, store, and OTLP trace/log decoder.
//! Supports error events, APM transactions, sessions, cron check-ins, structured logs, client reports, and OTLP signals.
pub mod apm;
pub mod dialect;
pub mod logs;
pub mod otlp;
pub mod profile;

pub use apm::EndpointNaming;

use brotli::Decompressor;
use flate2::read::{GzDecoder, ZlibDecoder};
use serde_json::Value;
use std::io::Read;

pub const MAX_BODY: usize = 4 * 1024 * 1024;
pub const MAX_DECODED: usize = 16 * 1024 * 1024;
pub const MAX_EVENT: usize = 512 * 1024;
pub const MAX_TRANSACTION: usize = 4 * 1024 * 1024;
pub const MAX_ITEMS: usize = 100;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(pub &'static str);

#[derive(Debug)]
pub struct Envelope {
    pub header: Value,
    pub events: Vec<Value>,
    pub transactions: Vec<apm::ExtractedTransaction>,
    pub profiles: Vec<profile::ExtractedProfile>,
    pub sessions: Vec<apm::SessionBucket>,
    pub check_ins: Vec<apm::ExtractedCheckIn>,
    pub client_reports: Vec<apm::ClientReport>,
    pub logs: Vec<logs::ExtractedLog>,
    pub ignored: Vec<String>,
}

impl Envelope {
    pub fn apply_endpoint_naming(&mut self, naming: EndpointNaming) {
        for tx in &mut self.transactions {
            tx.apply_endpoint_naming(naming);
        }
        self.reconcile_profiles();
    }

    pub fn reconcile_profiles(&mut self) {
        if self.profiles.is_empty() || self.transactions.is_empty() {
            return;
        }
        for prof in &mut self.profiles {
            let matched = self.transactions.iter().find(|tx| {
                prof.transaction_id.as_deref() == Some(tx.event_id.as_str())
                    || (prof.trace_id.is_some() && prof.trace_id == tx.trace_id)
            });
            if let Some(tx) = matched {
                prof.reconcile_transaction_name(&tx.transaction_name);
            }
        }
    }
}

fn decompress_if_needed<'a>(
    body: &'a [u8],
    encoding: &str,
    max_decoded: usize,
    exceeded_err: &'static str,
) -> Result<std::borrow::Cow<'a, [u8]>, DecodeError> {
    if body.len() > MAX_BODY {
        return Err(DecodeError("compressed body exceeds 4 MiB"));
    }
    if matches!(encoding, "" | "identity") {
        if body.len() > max_decoded {
            return Err(DecodeError(exceeded_err));
        }
        return Ok(std::borrow::Cow::Borrowed(body));
    }
    let reader: Box<dyn Read + '_> = match encoding {
        "gzip" => Box::new(GzDecoder::new(body)),
        "deflate" => Box::new(ZlibDecoder::new(body)),
        "br" => Box::new(Decompressor::new(body, 4096)),
        _ => return Err(DecodeError("unsupported content encoding")),
    };
    let mut bytes = Vec::new();
    reader
        .take((max_decoded + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| DecodeError("invalid compressed body"))?;
    if bytes.len() > max_decoded {
        return Err(DecodeError(exceeded_err));
    }
    Ok(std::borrow::Cow::Owned(bytes))
}

pub fn decode(body: &[u8], encoding: &str) -> Result<Envelope, DecodeError> {
    let decoded = decompress_if_needed(
        body,
        encoding,
        MAX_DECODED,
        "decoded envelope exceeds 16 MiB",
    )?;
    parse(&decoded)
}

pub fn decode_store(body: &[u8], encoding: &str) -> Result<Value, DecodeError> {
    let decoded = decompress_if_needed(body, encoding, MAX_EVENT, "event exceeds 512 KiB")?;
    let event = object(&decoded)?;
    if event
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|t| !matches!(t, "error" | "default" | "event"))
    {
        return Err(DecodeError(
            "non-error event not accepted on store endpoint",
        ));
    }
    Ok(event)
}

fn object(bytes: &[u8]) -> Result<Value, DecodeError> {
    let v: Value = serde_json::from_slice(bytes).map_err(|_| DecodeError("invalid JSON"))?;
    if !v.is_object() {
        return Err(DecodeError("expected JSON object"));
    }
    Ok(v)
}

fn line<'a>(bytes: &'a [u8], pos: &mut usize) -> &'a [u8] {
    let start = *pos;
    let end = bytes[start..]
        .iter()
        .position(|b| *b == b'\n')
        .map_or(bytes.len(), |n| start + n);
    *pos = (end + 1).min(bytes.len());
    &bytes[start..end]
}

fn parse(bytes: &[u8]) -> Result<Envelope, DecodeError> {
    let mut pos = 0;
    let header = object(line(bytes, &mut pos))?;
    let mut envelope = Envelope {
        header,
        events: vec![],
        transactions: vec![],
        profiles: vec![],
        sessions: vec![],
        check_ins: vec![],
        client_reports: vec![],
        logs: vec![],
        ignored: vec![],
    };
    let mut count = 0;
    while pos < bytes.len() {
        count += 1;
        if count > MAX_ITEMS {
            return Err(DecodeError("too many envelope items"));
        }
        let item = object(line(bytes, &mut pos))?;
        let kind = item
            .get("type")
            .and_then(Value::as_str)
            .ok_or(DecodeError("missing item type"))?;
        let payload = if let Some(length) = item.get("length") {
            let length = length
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(DecodeError("invalid item length"))?;
            let end = pos
                .checked_add(length)
                .filter(|n| *n <= bytes.len())
                .ok_or(DecodeError("truncated item"))?;
            let payload = &bytes[pos..end];
            pos = end;
            if pos < bytes.len() {
                if bytes[pos] != b'\n' {
                    return Err(DecodeError("invalid item boundary"));
                }
                pos += 1;
            }
            payload
        } else {
            line(bytes, &mut pos)
        };
        match kind {
            "event" => {
                if payload.len() > MAX_EVENT {
                    return Err(DecodeError("event exceeds 512 KiB"));
                }
                let mut event = object(payload)?;
                if event
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|t| !matches!(t, "error" | "default" | "event"))
                {
                    envelope.ignored.push("non_error_event".into());
                    continue;
                }
                if event.get("event_id").is_none()
                    && let Some(id) = envelope.header.get("event_id")
                {
                    event["event_id"] = id.clone();
                }
                envelope.events.push(event);
            }
            "transaction" => {
                if payload.len() > MAX_TRANSACTION {
                    return Err(DecodeError("transaction exceeds 4 MiB"));
                }
                let tx = apm::extract_transaction(payload, &envelope.header)?;
                envelope.transactions.push(tx);
            }
            "span" => {
                if payload.len() > MAX_TRANSACTION {
                    return Err(DecodeError("span batch exceeds 4 MiB"));
                }
                envelope
                    .transactions
                    .extend(apm::extract_span_v2_transactions(
                        payload,
                        &envelope.header,
                    )?);
            }
            "profile" => {
                if payload.len() > profile::MAX_PROFILE {
                    return Err(DecodeError("profile exceeds 4 MiB"));
                }
                if let Some(prof) = profile::extract_profile(payload, &envelope.header)? {
                    envelope.profiles.push(prof);
                }
            }
            "session" => {
                if let Some(sess) = apm::extract_session(payload)? {
                    envelope.sessions.push(sess);
                }
            }
            "sessions" => {
                envelope.sessions.extend(apm::extract_sessions(payload)?);
            }
            "check_in" => {
                envelope.check_ins.push(apm::extract_check_in(payload)?);
            }
            "client_report" => {
                let report = apm::extract_client_report(payload)?;
                envelope.client_reports.push(report);
            }
            "log" | "logs" => {
                if payload.len() > MAX_TRANSACTION {
                    return Err(DecodeError("log batch exceeds 4 MiB"));
                }
                envelope
                    .logs
                    .extend(logs::extract_sentry_logs(payload, &envelope.header)?);
            }
            _ => {
                envelope.ignored.push(kind.to_owned());
            }
        }
    }
    envelope.reconcile_profiles();
    Ok(envelope)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn skips_binary_item_without_corrupting_next_event() {
        let bytes = b"{}\n{\"type\":\"attachment\",\"length\":3}\n\xff\n\x00\n{\"type\":\"event\"}\n{\"message\":\"hello\"}";
        let e = decode(bytes, "identity").unwrap();
        assert_eq!(e.events[0]["message"], "hello");
        assert_eq!(e.ignored, ["attachment"]);
    }
    #[test]
    fn rejects_truncation_and_bad_boundary() {
        assert!(decode(b"{}\n{\"type\":\"event\",\"length\":9}\n{}", "").is_err());
        assert!(decode(b"{}\n{\"type\":\"event\",\"length\":2}\n{}x", "").is_err());
        assert!(decode(b"{}\n{\"type\":\"event\",\"length\":-1}\n{}", "").is_err());
    }
    #[test]
    fn bounds_decompression() {
        use std::io::Write;
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(&vec![b' '; MAX_DECODED + 1]).unwrap();
        assert!(decode(&gzip.finish().unwrap(), "gzip").is_err());
    }
    #[test]
    fn decodes_profile_item_in_envelope() {
        let prof = serde_json::json!({
            "event_id": "11111111111141118111111111111111",
            "platform": "ruby",
            "transaction": {"id": "22222222222242228222222222222222", "name": "OrdersController#show"},
            "profile": {
                "frames": [{"function": "work", "filename": "app/services/work.rb", "lineno": 7, "in_app": true}],
                "stacks": [[0]],
                "samples": [{"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "5000000"}]
            }
        })
        .to_string();
        let bytes = format!(
            "{{}}\n{{\"type\":\"profile\",\"length\":{}}}\n{}\n",
            prof.len(),
            prof
        );
        let env = decode(bytes.as_bytes(), "identity").unwrap();
        assert_eq!(env.profiles.len(), 1);
        assert_eq!(env.profiles[0].top_function.as_deref(), Some("work"));
    }
    #[test]
    fn reconciles_profile_transaction_name_with_transaction_item() {
        let tx = serde_json::json!({
            "event_id": "22222222222242228222222222222222",
            "type": "transaction",
            "transaction": "OrdersController#show",
            "start_timestamp": 1700000000.0,
            "timestamp": 1700000000.05,
            "contexts": {"trace": {"trace_id": "aaaa1111bbbb2222cccc3333dddd4444", "span_id": "1111222233334444", "op": "http.server"}},
            "spans": []
        })
        .to_string();
        let prof = serde_json::json!({
            "event_id": "11111111111141118111111111111111",
            "platform": "ruby",
            "transaction": {"id": "22222222222242228222222222222222", "name": "/orders/1", "trace_id": "aaaa1111bbbb2222cccc3333dddd4444"},
            "profile": {
                "frames": [{"function": "compute_digest", "filename": "app/services/tax_signature_calculator.rb", "lineno": 8, "in_app": true}],
                "stacks": [[0]],
                "samples": [{"stack_id": 0, "thread_id": "0", "elapsed_since_start_ns": "5000000"}]
            }
        })
        .to_string();
        let bytes = format!(
            "{{}}\n{{\"type\":\"transaction\",\"length\":{}}}\n{}\n{{\"type\":\"profile\",\"length\":{}}}\n{}\n",
            tx.len(),
            tx,
            prof.len(),
            prof
        );
        let env = decode(bytes.as_bytes(), "identity").unwrap();
        assert_eq!(env.profiles.len(), 1);
        assert_eq!(env.profiles[0].transaction_name, "OrdersController#show");
        let compact: Value = serde_json::from_slice(&env.profiles[0].compact_payload).unwrap();
        assert_eq!(compact["transaction"], "OrdersController#show");
    }
}

#[cfg(test)]
mod boundary_tests {
    use super::*;

    fn compressed(body: &[u8], encoding: &str) -> Vec<u8> {
        use std::io::Write;
        if encoding == "gzip" {
            let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            writer.write_all(body).unwrap();
            writer.finish().unwrap()
        } else {
            let mut writer =
                flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
            writer.write_all(body).unwrap();
            writer.finish().unwrap()
        }
    }

    #[test]
    fn identity_and_compressed_paths_have_matching_results() {
        for body in [
            b"{\"event_id\":\"abc\"}\n{\"type\":\"attachment\",\"length\":3}\n\xff\n\x00\n{\"type\":\"event\"}\n{\"message\":\"hello\"}".as_slice(),
            b"{}\n{\"type\":\"event\",\"length\":2}\n{}x",
            b"{}\n{\"type\":\"event\",\"length\":9}\n{}",
            b"{}\n{\"type\":\"event\"}\n[]",
            b"{}\n{}\n{}",
            b"invalid",
        ] {
            let expected = decode(body, "");
            for encoding in ["identity", "gzip", "deflate"] {
                let wire = if encoding == "identity" {
                    body.to_vec()
                } else {
                    compressed(body, encoding)
                };
                match (&expected, decode(&wire, encoding)) {
                    (Ok(expected), Ok(actual)) => {
                        assert_eq!(actual.header, expected.header);
                        assert_eq!(actual.events, expected.events);
                        assert_eq!(actual.ignored, expected.ignored);
                    }
                    (Err(expected), Err(actual)) => assert_eq!(actual.0, expected.0),
                    (expected, actual) => panic!("{encoding}: {expected:?} != {actual:?}"),
                }
            }
        }
    }

    #[test]
    fn identity_preserves_exact_wire_event_and_item_limits() {
        for encoding in ["", "identity"] {
            let mut body = b"{}".to_vec();
            body.resize(MAX_BODY, b' ');
            assert!(decode(&body, encoding).unwrap().events.is_empty());
            body.push(b' ');
            assert_eq!(
                decode(&body, encoding).unwrap_err().0,
                "compressed body exceeds 4 MiB"
            );

            for size in [MAX_EVENT, MAX_EVENT + 1] {
                let mut body =
                    format!("{{}}\n{{\"type\":\"event\",\"length\":{size}}}\n{{}}").into_bytes();
                body.resize(body.len() + size - 2, b' ');
                let result = decode(&body, encoding);
                if size == MAX_EVENT {
                    assert_eq!(result.unwrap().events.len(), 1);
                } else {
                    assert_eq!(result.unwrap_err().0, "event exceeds 512 KiB");
                }
            }
            let mut body = format!(
                "{{}}\n{}",
                "{\"type\":\"attachment\"}\n{}\n".repeat(MAX_ITEMS)
            );
            assert_eq!(
                decode(body.as_bytes(), encoding).unwrap().ignored.len(),
                MAX_ITEMS
            );
            body.push_str("{\"type\":\"attachment\"}\n{}\n");
            assert_eq!(
                decode(body.as_bytes(), encoding).unwrap_err().0,
                "too many envelope items"
            );
        }
    }

    #[test]
    fn compressed_paths_preserve_exact_decoded_limit() {
        let mut body = b"{}".to_vec();
        body.resize(MAX_DECODED, b' ');
        for encoding in ["gzip", "deflate"] {
            let wire = compressed(&body, encoding);
            assert!(wire.len() <= MAX_BODY);
            assert!(decode(&wire, encoding).unwrap().events.is_empty());
        }
        body.push(b' ');
        for encoding in ["gzip", "deflate"] {
            assert_eq!(
                decode(&compressed(&body, encoding), encoding)
                    .unwrap_err()
                    .0,
                "decoded envelope exceeds 16 MiB"
            );
        }
    }

    #[test]
    fn valid_empty_header_inheritance_multiline_and_signal_filter() {
        assert!(decode(b"{}", "").unwrap().events.is_empty());
        let payload = b"{\n\"message\":\"hello\"\n}";
        let body = format!(
            "{{\"event_id\":\"abc\"}}\n{{\"type\":\"event\",\"length\":{}}}\n{}\n{{\"type\":\"event\"}}\n{{\"type\":\"transaction\"}}",
            payload.len(),
            std::str::from_utf8(payload).unwrap()
        );
        let e = decode(body.as_bytes(), "").unwrap();
        assert_eq!(e.events[0]["event_id"], "abc");
        assert_eq!(e.ignored, ["non_error_event"]);
    }
    #[test]
    fn rejects_invalid_shapes_encodings_and_size_limits() {
        for body in [
            b"invalid".as_slice(),
            b"[]",
            b"{}\n{}\n{}",
            b"{}\n{\"type\":\"event\"}\n[]",
            b"{}\n{\"type\":\"event\",\"length\":\"x\"}\n{}",
        ] {
            assert!(decode(body, "").is_err());
        }
        assert!(decode(b"{}", "br").is_err());
        assert!(decode(b"bad gzip", "gzip").is_err());
        assert!(decode(&vec![0; MAX_BODY + 1], "").is_err());
        let body = format!(
            "{{}}\n{{\"type\":\"event\"}}\n{{\"message\":\"{}\"}}",
            "x".repeat(MAX_EVENT)
        );
        assert!(decode(body.as_bytes(), "").is_err());
        let body = format!(
            "{{}}\n{}",
            "{\"type\":\"attachment\"}\n{}\n".repeat(MAX_ITEMS + 1)
        );
        assert!(decode(body.as_bytes(), "").is_err());
    }
    #[test]
    fn supports_deflate_and_brotli_and_store_and_transactions() {
        use std::io::Write;
        let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder
            .write_all(b"{}\n{\"type\":\"event\"}\n{\"message\":\"deflate\"}")
            .unwrap();
        assert_eq!(
            decode(&encoder.finish().unwrap(), "deflate")
                .unwrap()
                .events[0]["message"],
            "deflate"
        );

        let tx_envelope = concat!(
            "{\"event_id\":\"11111111111141118111111111111111\"}\n",
            "{\"type\":\"transaction\"}\n",
            "{\"transaction\":\"UsersController#show\",\"start_timestamp\":1764974880.0,\"timestamp\":1764974880.05,\"spans\":[]}\n",
            "{\"type\":\"client_report\"}\n",
            "{\"discarded_events\":[{\"reason\":\"sample_rate\",\"category\":\"transaction\",\"quantity\":3}]}"
        );
        let mut br_out = Vec::new();
        {
            let mut br = brotli::CompressorWriter::new(&mut br_out, 4096, 4, 22);
            br.write_all(tx_envelope.as_bytes()).unwrap();
        }
        let decoded = decode(&br_out, "br").unwrap();
        assert_eq!(decoded.transactions.len(), 1);
        assert_eq!(
            decoded.transactions[0].transaction_name,
            "UsersController#show"
        );
        assert_eq!(decoded.client_reports.len(), 1);
        assert_eq!(decoded.client_reports[0].discarded_events[0].quantity, 3);

        let store_ev = decode_store(br#"{"message":"legacy store"}"#, "").unwrap();
        assert_eq!(store_ev["message"], "legacy store");
        let ruby_ev = decode(
            b"{}\n{\"type\":\"event\"}\n{\"type\":\"event\",\"message\":\"ruby error\"}",
            "",
        )
        .unwrap();
        assert_eq!(ruby_ev.events.len(), 1);
        let meta_env = decode(
            concat!(
                "{}\n",
                "{\"type\":\"session\"}\n{\"init\":true,\"status\":\"ok\",\"attrs\":{\"release\":\"next@1\",\"environment\":\"production\"}}\n",
                "{\"type\":\"sessions\"}\n{\"attrs\":{\"release\":\"rails@1\",\"environment\":\"production\"},\"aggregates\":[{\"exited\":5,\"errored\":1,\"crashed\":0}]}\n",
                "{\"type\":\"check_in\"}\n{\"monitor_slug\":\"daily-job\",\"status\":\"ok\",\"duration\":0.42}\n",
                "{\"type\":\"log\"}\n{\"items\":[{\"timestamp\":1764974880.1,\"level\":\"warn\",\"body\":\"Slow query 45ms\",\"trace_id\":\"11111111111111111111111111111111\"}]}\n"
            ).as_bytes(),
            "",
        )
        .unwrap();
        assert_eq!(meta_env.sessions.len(), 2);
        assert_eq!(meta_env.check_ins.len(), 1);
        assert_eq!(meta_env.logs.len(), 1);
        assert_eq!(meta_env.logs[0].level, "warn");
        assert_eq!(meta_env.check_ins[0].monitor_slug, "daily-job");
        assert!(decode_store(br#"{"type":"transaction"}"#, "").is_err());
        assert!(decode(b"{}", "zstd").is_err());
    }
}
