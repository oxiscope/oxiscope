# RFC 0003: Pure OTel + Sentry-Compatible APM & 100x+ Scale Architecture

- Status: **Implemented on `main` (Verified E2E & Open-Loop 300x)**
- License: **Apache-2.0** (clean-room implementation; zero AGPL-3.0 / FSL-1.1 code or derivation)
- Owner crates: `oxi-ingest`, `oxi-catalog`, `oxi-server`, `oxi-mcp`

---

## 1. Clean-Room & Licensing Boundary

Oxiscope retains **Apache-2.0** across the entire workspace. To guarantee zero license contamination:

1. **No AGPL / FSL reference or porting**: Never inspect, copy, or translate source code from `rustrak` (AGPL-3.0) or Sentry Server / Relay (FSL-1.1).
2. **Permissive primary specifications & SDKs only**:
   - Public Sentry wire protocol specifications (DSN, Envelope framing, `/store/`, `/api/tunnel`, `X-Sentry-Auth`, `X-Sentry-Rate-Limits`, Release Health `session`/`sessions`, Cron Monitors `check_in`, Sentry v11 `SpanStreaming` v2).
   - OpenTelemetry OTLP/HTTP Trace specification (`/v1/traces`, protobuf `ExportTraceServiceRequest` and OTLP JSON).
   - Official MIT / Apache-2.0 SDKs (`sentry-ruby` / `sentry-rails` / `sentry-sidekiq`, `@sentry/node`, `@sentry/browser`, `@opentelemetry/exporter-trace-otlp-proto`, `@opentelemetry/exporter-trace-otlp-http`).
3. **Permissive dependency tree**: Root workspace uses permissive crates (`axum`, `prost`, `rusqlite`, `dashmap`, `zstd`, `flate2`, `brotli`, `blake3`, `chrono`, `uuid`, `url`). Note: `oxi-ingest` defines minimal clean-room `prost::Message` wire structs in `crates/oxi-ingest/src/otlp.rs` with zero `tonic`/FSL coupling.

---

## 2. Scale & Dual-Path Storage Math (1x → 100x+)

Baseline production target: **130,000,000 requests/month** (`1.3 億 req/mo`):

- **1x Baseline**: `1.3 × 10^8 / (30 × 86,400) = 50.15 RPS` sustained
- **10x**: `501.5 RPS` sustained
- **100x Target**: `5,015 RPS` sustained (`~13.09B req/mo`)
- **300x Headroom Verified**: `15,000 RPS` sustained (`~38.88B req/mo`)

### Why Dual-Path Storage Is Used

- **Error Path (`event` / `/store/` / OTLP exception span events)**:
  Routed through the durable SQLite WAL `synchronous=FULL` receipt `inbox` → `issues` + `events`, guaranteeing zero-loss receipt persistence with `trace_id` indexing for APM correlation.
- **APM & Telemetry Path (`transaction`, `span` v2, `otlp`, `session`/`sessions`, `check_in`, `client_report`)**:
  Decoded once per request (`MAX_BODY = 4 MiB`, `MAX_DECODED = 16 MiB`, `MAX_TRANSACTION = 4 MiB`), then aggregated lock-sharded in memory via `DashMap` into sample-rate weighted **1-minute rollups** (`RollupAcc` + 256-byte **64-bucket `LatencyHistogram`** scaled by `1 / sample_rate`), **SQL rollups**, and **Release Health session rollups**. High-value traces (errors, N+1 queries, high allocations, profiled requests, or slow outliers `>= 250 ms`) and tail-sampled baseline exemplars (first `16/min` at 1:1 then `1:16`) are compressed with **Zstd** into `apm_traces` carrying Horvitz–Thompson `sample_weight` so aggregate trace trees remain population-unbiased, and batches flush to SQLite on a 1s cadence (`--apm-flush-ms`, or explicitly via `POST /api/v1/apm/flush`). Raw traces, profiles, logs, and check-ins are pruned after `--trace-retention-days` (default `7`) and 1-minute rollups/deploys after `--rollup-retention-days` (default `90`), while error issues/events are retained.

---

## 3. Multi-Protocol Wire Compatibility Contract

1. **Sentry Envelope & Store**:
   - `POST /api/{project}/envelope/` and `/envelope`
   - `POST /api/{project}/store/` and `/store`
   - Item types: classic `"transaction"`, **Sentry v11 SpanStreaming v2** (`"type": "span"`, `application/vnd.sentry.items.span.v2+json` including batch `{"version":2,"items":[...]}` linked by `sentry.segment.id` / `sentry.segment.name` / `is_segment`), `"event"`, `"session"`, `"sessions"`, `"check_in"`, `"client_report"`.
2. **Next.js / Browser Envelope Tunnel (No SSRF)**:
   - `POST /api/tunnel` and `/api/tunnel/`
   - Extracts `dsn` from the first Envelope header line, validates that the embedded `ingest_key` and project exist in `projects` (constant-time lookup), and ingests directly into local storage without acting as an open outbound HTTP proxy.
3. **Native OpenTelemetry OTLP/HTTP Traces**:
   - `POST /v1/traces`, `POST /api/{project}/otlp/v1/traces`, `POST /api/{project}/integration/otlp/v1/traces`
   - Supports both **`application/x-protobuf`** and **`application/json`** (16-byte/8-byte binary IDs, base64 IDs, or hex IDs).
   - Converts root/server/consumer spans + descendant spans into Oxiscope APM transactions and extracts OTLP `"exception"` span events into grouped error issues linked by `trace_id`.
4. **Multi-Project Auth & Priority Shedding**:
   - SQLite `projects(id, slug, name, ingest_key, created_at)`, seeded with project `1` (`default`).
   - Accepts `?sentry_key=`, `X-Sentry-Auth`, `Authorization: Sentry ...` / `Bearer ...`, `X-Oxiscope-Key`, and `envelope.header.dsn`.
   - Supports `identity`, `gzip`, `deflate`, and `br` (Brotli) request bodies.
   - Under overload (`ApmOverload`), sheds APM admission with `429 Too Many Requests`, `Retry-After: 60`, and `X-Sentry-Rate-Limits: 60:transaction:project`, preserving durable error event admission.
5. **Migration Relay & Webhook Alerts**:
   - `--forward-errors-dsn` mirrors accepted error events asynchronously to an upstream Sentry DSN during parallel validation.
   - `--alert-webhook-url` dispatches asynchronous Slack/Discord/custom JSON webhook notifications on `issue.created` and `issue.regression`.

---

## 4. Pure OTel + Sentry Span Attribution, Scoring & N+1 Performance Issues

### Exclusive Interval-Union Breakdown

Child spans are clamped to `[tx_start_us, tx_end_us]` and merged in non-overlapping priority order:

1. `db_us` = union of database intervals (`db.*`, `instantiation.active_record`, etc.)
2. `cache_us` = union of `cache.*` intervals minus `Db`
3. `http_us` = union of `http.client*` intervals minus `Db ∪ Cache`
4. `view_us` = union of view/template/render intervals minus `Db ∪ Cache ∪ Http`
5. `app_us` = `duration_us.saturating_sub(db_us + cache_us + http_us + view_us)` (pure OTel/Sentry terminology, stamped with SDK/OTLP `platform` such as `ruby`, `node`, `javascript`, `otel`).

### Sentry-Standard Endpoint Metrics (`LatencyHistogram` 64-Bucket Log-Linear)

- **Compact Histogram**: `[u32; 64]` (256-byte little-endian BLOB) merged losslessly across arbitrary minute windows to compute `p50`, `p95`, `p99`, and histogram buckets.
- **Apdex (`T = 300ms` / `300_000 µs`)**: `(satisfied + 0.5 * tolerating) / total` (`tolerating = (300ms, 1200ms]`).
- **User Misery (`4T = 1200ms` / `1_200_000 µs`)**: `(miserable + 5.0) / (total + 100.0)` smoothed misery ratio matching Sentry Performance thresholds.
- **Endpoint Ranking**: `impact_score` and `total_time_pct` across `project_id`, `environment`, `platform`, and `op_class` (`http`, `queue`, `browser`).

### SQL Normalizer & Unified Issue Lifecycle (`error` + `performance`)

- Strips `/* ... */` / `-- ...` comments, preserves quoted identifiers, normalizes string/numeric/`$N` bind literals to `?`, folds `IN (?, ?, ...)`, and fingerprints with 16 hex chars of `blake3`.
- Skips cached queries and transaction control (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `SCHEMA`), and flags **N+1** when `exec_count >= 5` and (`sum_duration_us >= 2_000` or `exec_count >= 10`).
- Automatically synthesizes **`category = "performance"`** issues (`N+1 DB Query: ...`, id `blake3("perf-n1-v1:{project_id}:{tx}:{sql_fp}")`) in the unified `issues` table.
- Supports `unresolved` / `resolved` / `ignored` lifecycle transitions via `PATCH /api/v1/issues/{id}` and `POST /api/v1/issues/{id}/status`, automatically reopening resolved issues as `unresolved` with `regression_count += 1` when recurring errors or N+1 queries arrive.

---

## 5. SQLite Schema v8 (upgraded from v4)

Implemented in [crates/oxi-catalog/src/lib.rs](../../crates/oxi-catalog/src/lib.rs) and [crates/oxi-catalog/src/apm.rs](../../crates/oxi-catalog/src/apm.rs) (`schema_version: 8` in `/api/v1/capabilities`):

- `projects(id, slug, name, ingest_key, created_at)`
- `issues(id, title, count, first_seen, last_seen, latest_event_id, project_id, category, status, level, platform, culprit, regression_count)`
- `events(id, issue_id, received_at, payload, trace_id, project_id)`
- `apm_rollups_1m(..., platform, ..., sum_app_us, sum_allocations, histogram)`
- `apm_sql_rollups_1m(project_id, environment, transaction_name, sql_fingerprint, bucket_minute, sample_sql, source_location, exec_count, tx_count, n_plus_one_tx_count, sum_duration_us)`
- `apm_traces(..., platform, ..., app_us, span_count, has_n_plus_one, sample_reason, payload_zstd)`
- `release_health_1m(project_id, environment, release_name, bucket_minute, total_sessions, errored_sessions, crashed_sessions, abnormal_sessions)`
- `cron_monitors(...)` + `cron_checkins(...)`
- `client_reports_1m(project_id, bucket_minute, reason, category, quantity)`
