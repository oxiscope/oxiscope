//! Bounded Sentry envelope decoder. Error events only; other item types are reported.
use flate2::read::{GzDecoder, ZlibDecoder};
use serde_json::Value;
use std::io::Read;

pub const MAX_BODY: usize = 1024 * 1024;
pub const MAX_DECODED: usize = 8 * 1024 * 1024;
pub const MAX_EVENT: usize = 256 * 1024;
pub const MAX_ITEMS: usize = 100;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct DecodeError(pub &'static str);

#[derive(Debug)]
pub struct Envelope {
    pub header: Value,
    pub events: Vec<Value>,
    pub ignored: Vec<String>,
}

pub fn decode(body: &[u8], encoding: &str) -> Result<Envelope, DecodeError> {
    if body.len() > MAX_BODY {
        return Err(DecodeError("compressed body exceeds 1 MiB"));
    }
    // The wire limit is stricter than the decoded limit, so identity bodies can
    // be parsed directly without allocating a second buffer for the envelope.
    if matches!(encoding, "" | "identity") {
        return parse(body);
    }
    let reader: Box<dyn Read + '_> = match encoding {
        "gzip" => Box::new(GzDecoder::new(body)),
        "deflate" => Box::new(ZlibDecoder::new(body)),
        _ => return Err(DecodeError("unsupported content encoding")),
    };
    let mut bytes = Vec::new();
    reader
        .take((MAX_DECODED + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| DecodeError("invalid compressed body"))?;
    if bytes.len() > MAX_DECODED {
        return Err(DecodeError("decoded envelope exceeds 8 MiB"));
    }
    parse(&bytes)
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
        if kind != "event" {
            envelope.ignored.push(kind.to_owned());
            continue;
        }
        if payload.len() > MAX_EVENT {
            return Err(DecodeError("event exceeds 256 KiB"));
        }
        let mut event = object(payload)?;
        if event
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|t| !matches!(t, "error" | "default"))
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
                "compressed body exceeds 1 MiB"
            );

            for size in [MAX_EVENT, MAX_EVENT + 1] {
                let mut body =
                    format!("{{}}\n{{\"type\":\"event\",\"length\":{size}}}\n{{}}").into_bytes();
                body.resize(body.len() + size - 2, b' ');
                let result = decode(&body, encoding);
                if size == MAX_EVENT {
                    assert_eq!(result.unwrap().events.len(), 1);
                } else {
                    assert_eq!(result.unwrap_err().0, "event exceeds 256 KiB");
                }
            }
            let mut body = format!("{{}}\n{}", "{\"type\":\"session\"}\n{}\n".repeat(MAX_ITEMS));
            assert_eq!(
                decode(body.as_bytes(), encoding).unwrap().ignored.len(),
                MAX_ITEMS
            );
            body.push_str("{\"type\":\"session\"}\n{}\n");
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
                "decoded envelope exceeds 8 MiB"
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
            "{\"type\":\"session\"}\n{}\n".repeat(MAX_ITEMS + 1)
        );
        assert!(decode(body.as_bytes(), "").is_err());
    }
    #[test]
    fn supports_deflate() {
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
    }
}
