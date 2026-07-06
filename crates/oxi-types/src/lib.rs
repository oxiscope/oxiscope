//! Canonical Arrow schemas for the four signals (logs, spans, metrics_*, usage)
//! and semconv normalization. Source of truth: docs/rfcs/0001-canonical-schemas.md.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

/// UTC nanosecond timestamp, the only timestamp type in oxiscope (RFC 0001 §4).
pub fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

/// POC access-log table: the canonical `logs` schema with the HTTP-server
/// attributes promoted to real columns, as compaction would do for a stream
/// dominated by HTTP semconv attributes (RFC 0001 §logs).
///
/// Column ↔ OTel semconv mapping (dots become underscores in the POC so the
/// benchmark SQL needs no quoting; the real engine stores dotted names):
///
/// | column                      | semconv attribute            |
/// |-----------------------------|------------------------------|
/// | http_request_method         | http.request.method          |
/// | url_path                    | url.path                     |
/// | http_response_status_code   | http.response.status_code    |
/// | response_body_size          | http.response.body.size      |
/// | duration_ms                 | span duration / event value  |
/// | client_address              | client.address               |
/// | user_agent                  | user_agent.original          |
/// | referer                     | http.request.header.referer  |
///
/// CloudFront standard-log fields map onto the same columns
/// (cs-method → http_request_method, sc-status → http_response_status_code,
/// cs-uri-stem → url_path, c-ip → client_address, time-taken → duration_ms).
pub fn access_logs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("timestamp", timestamp_type(), false),
        Field::new("service_name", DataType::Utf8, false),
        Field::new("http_request_method", DataType::Utf8, false),
        Field::new("url_path", DataType::Utf8, false),
        Field::new("http_response_status_code", DataType::UInt16, false),
        Field::new("response_body_size", DataType::UInt64, false),
        Field::new("duration_ms", DataType::Float64, false),
        Field::new("client_address", DataType::Utf8, false),
        Field::new("user_agent", DataType::Utf8, false),
        Field::new("referer", DataType::Utf8, true),
        // Promoted application attribute (RFC 0001: hot attrs become real
        // columns): e.g. the tenant UUID an importer extracts from CloudFront
        // video paths like /v/<uuid>/hls/... — null for non-tenant traffic.
        Field::new("tenant_id", DataType::Utf8, true),
    ]))
}

/// Per-(day, tenant) rollup table the compactor derives from access_logs —
/// the shape that makes "each tenant's traffic over any period" a
/// milliseconds query regardless of raw volume (RFC 0002 rollups).
pub fn tenant_daily_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("timestamp", timestamp_type(), false),
        Field::new("tenant_id", DataType::Utf8, false),
        Field::new("requests", DataType::UInt64, false),
        Field::new("bytes", DataType::UInt64, false),
    ]))
}

/// POC `usage` signal table (RFC 0001 §usage), the shape CloudFront/S3
/// CloudWatch metrics and CUR rows normalize into.
pub fn usage_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("timestamp", timestamp_type(), false),
        Field::new("provider", DataType::Utf8, false),
        Field::new("service", DataType::Utf8, false),
        Field::new("resource_id", DataType::Utf8, true),
        Field::new("metric", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("unit", DataType::Utf8, false),
    ]))
}
