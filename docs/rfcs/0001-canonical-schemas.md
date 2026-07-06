# RFC 0001: Canonical Arrow schemas (v0 — DRAFT)

- Status: **DRAFT v0** — versioned, *not frozen*. Freeze gate: ≥30 days of real
  dogfood data AND the pathological many-field stream test (PLAN.md §5, weeks 2–4)
  passing. Expect breaking revisions until then.
- Date: 2026-07-04
- Owner crate: `oxi-types`

## Principles

1. **Schema-on-write wide tables + variant overflow.** Well-known (OTel stable
   semconv) fields are real columns; everything else spills into a JSON-encoded
   overflow column. Hot overflow keys get promoted to real columns at compaction
   (see RFC 0002 §heterogeneous-segment reads).
2. **DuckDB-readability is a contract.** Overflow/variant columns are plain
   `Utf8` JSON strings for now — no Parquet VARIANT logical type until DuckDB,
   Athena, and Spark all read it. CI has a `duckdb-reads-the-bucket` check.
3. **Tenant is reserved from day one.** Every table carries
   `tenant: Dictionary(Int32, Utf8)` (default `"default"`) and every bucket path
   a tenant prefix, even though v0.1 is single-tenant. Retrofitting tenancy into
   a shipped segment format is the canonical forced-rewrite.
4. **Timestamps** are `Timestamp(Nanosecond, UTC)` everywhere. Calendar
   aggregation ("daily GB served") is computed in UTC by default with an
   explicit, queryable timezone parameter — WoW/YoY numbers must not silently
   depend on server locale.
5. **IDs are bytes, not hex strings**: `trace_id FixedSizeBinary(16)`,
   `span_id FixedSizeBinary(8)`. OTLP/JSON hex encoding (a proto3-JSON
   deviation) is normalized at ingest.

## `logs`

| column | type | notes |
|---|---|---|
| tenant | Dict(Int32, Utf8) | reserved, `"default"` |
| timestamp | Timestamp(ns, UTC) | OTLP `time_unix_nano`; falls back to `observed_time_unix_nano` |
| observed_timestamp | Timestamp(ns, UTC) | |
| service_name | Dict(Int32, Utf8) | promoted from resource; sort key #1 |
| severity_number | Int32 | OTLP enum; 0 = UNSPECIFIED |
| severity_text | Dict(Int32, Utf8) | |
| body | Utf8 | string bodies verbatim; non-string AnyValue JSON-encoded |
| trace_id | FixedSizeBinary(16), null | bloom filter at compaction |
| span_id | FixedSizeBinary(8), null | |
| trace_flags | UInt8, null | |
| scope_name / scope_version | Dict(Int32, Utf8), null | |
| resource | Utf8 (JSON), null | resource attrs not promoted |
| attrs | Utf8 (JSON), null | overflow column |
| promoted attr columns | varies | added per-segment at compaction; catalog tracks the set |
| schema_url | Dict(Int32, Utf8), null | semconv version provenance |

Sort order within segments: `(service_name, timestamp)`.

## `spans`

| column | type | notes |
|---|---|---|
| tenant | Dict(Int32, Utf8) | |
| trace_id | FixedSizeBinary(16) | bloom filter |
| span_id | FixedSizeBinary(8) | bloom filter |
| parent_span_id | FixedSizeBinary(8), null | null ⇒ root span |
| name | Dict(Int32, Utf8) | |
| kind | Int8 | OTLP SpanKind enum |
| start_time | Timestamp(ns, UTC) | segment partitioning key |
| duration_ns | UInt64 | end − start; end_time derivable |
| status_code | Int8 | 0 unset / 1 ok / 2 error |
| status_message | Utf8, null | |
| service_name | Dict(Int32, Utf8) | sort key #1 |
| scope_name / scope_version | Dict(Int32, Utf8), null | |
| resource / attrs | Utf8 (JSON), null | |
| events | Utf8 (JSON), null | list of {time, name, attrs} |
| links | Utf8 (JSON), null | |
| schema_url | Dict(Int32, Utf8), null | |

Trace assembly (waterfall, trace-per-job): spans of one trace arrive across
batches/segments; the query layer gathers by `trace_id` via bloom-pruned scans.
Completeness rule for the Jobs view: a trace is rendered when its root span
arrives or after a 30-min watermark, whichever first; partial traces are
rendered with an explicit "incomplete" badge. **Hung/OOM-killed jobs never emit
a root span — job monitoring therefore requires absence alerting (PLAN.md §5, weeks 9–11),
not just trace queries.**

## `metrics_*` (one table per point type)

Tables: `metrics_gauge`, `metrics_sum`, `metrics_histogram`,
`metrics_exp_histogram`, `metrics_summary`.

Shared columns: `tenant`, `timestamp`, `start_timestamp (null)`,
`metric_name Dict`, `unit Dict(null)`, `service_name Dict`,
`attrs Utf8-JSON (null)`, `resource Utf8-JSON (null)`, `schema_url Dict(null)`.

Per-type value columns:

- gauge: `value Float64`
- sum: `value Float64`, `is_monotonic Boolean`, `temporality Int8`
- histogram: `count UInt64`, `sum Float64 (null)`, `min/max Float64 (null)`,
  `bucket_counts List<UInt64>`, `explicit_bounds List<Float64>`, `temporality Int8`
- exp_histogram: `count UInt64`, `sum Float64 (null)`, `scale Int32`,
  `zero_count UInt64`, `positive_offset Int32`, `positive_counts List<UInt64>`,
  `negative_offset Int32`, `negative_counts List<UInt64>`, `min/max (null)`,
  `temporality Int8` — maps 1:1 to Prometheus native histograms
- summary: `count UInt64`, `sum Float64`,
  `quantile_values List<Struct{quantile: Float64, value: Float64}>` —
  **first-class**: CloudWatch Metric Streams' OTLP output is Summary-typed
  (min/max at quantiles 0/1); mishandling it corrupts our own numbers.

**Temporality rule (decide before freeze, current position):** delta sums are
converted to cumulative at ingest per `(metric, attrs)` stream with a bounded
state window; points that can't be safely converted (stream eviction, resets)
are stored as-received with `temporality = DELTA` and the PromQL layer refuses
`rate()`/`increase()` over delta points rather than returning silently wrong
numbers. UTF-8/dotted metric names stored natively (`NoTranslation`).

## `usage` (fourth first-class signal)

| column | type | notes |
|---|---|---|
| tenant | Dict(Int32, Utf8) | |
| timestamp | Timestamp(ns, UTC) | period start |
| period | Dict(Int32, Utf8) | `hour` / `day` / `month` |
| provider | Dict(Int32, Utf8) | `aws` / `gcp` |
| account_id | Dict(Int32, Utf8) | |
| service | Dict(Int32, Utf8) | `cloudfront`, `s3`, … |
| region | Dict(Int32, Utf8), null | |
| resource_id | Utf8, null | distribution id, bucket name… |
| metric | Dict(Int32, Utf8) | e.g. `bytes_downloaded`, `timed_storage_byte_hrs` |
| value | Float64 | |
| unit | Dict(Int32, Utf8) | |
| cost_estimate | Float64, null | **labeled estimate**; unblended only in v0.1 — we ship *usage* analytics, not FinOps cost allocation (credits/RI/tax out of scope) |
| source | Dict(Int32, Utf8) | `cloudwatch` / `cur2` / `storage_lens` / `gcp_billing` |
| source_key | Utf8, null | CUR: billing_period + assembly ID — the **restatement upsert key** |
| tags | Utf8 (JSON), null | |
| ingested_at | Timestamp(ns, UTC) | |

Restatement semantics: CUR re-delivers the current billing period repeatedly.
The importer **replaces** all rows matching `(source, source_key ownership window)`
per delivery — never append-only (double-counting corrupts the growth numbers
that are the product's launch story).

## Explicitly deferred

Profiles signal (OTel profiles RC Q1 2026): path + artifact-slot space reserved
(RFC 0002), no schema until the spec stabilizes. RUM/session replay: out of scope.
