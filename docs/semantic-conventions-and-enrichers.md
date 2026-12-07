# Oxiscope Canonical Telemetry Contract & Thin Framework Enrichers

Oxiscope is designed as a **language- and framework-agnostic observability core** backed by standard **OpenTelemetry (OTLP)** and **Sentry** wire protocols (`POST /v1/traces`, `POST /v1/logs`, `POST /api/{project}/envelope/`).

Instead of building closed proprietary language agents (which lock monitoring platforms to a single runtime), Oxiscope separates responsibilities into three clean layers:

1. **Core Engine (`oxi-catalog`, `oxi-server`, `oxi-mcp`, UI)** — Operates exclusively on a canonical telemetry model (`CanonicalCategory`, normalized segments, `oxiscope.allocations`, `code.stacktrace`, normalized SQL groups, sampling flamegraphs, and logs). Zero framework-specific knowledge lives in storage or query code.
2. **Ingest Dialect Normalizer (`crates/oxi-ingest/src/dialect.rs`)** — Maps ecosystem-specific conventions (`sentry-rails`, `Rack::`, `ActionDispatch::`, `db.prisma`, `nextjs.`, `rsc.`, `Sidekiq`, `ActiveJob`, legacy `<sk-segment>`) into the canonical model at ingestion time.
3. **Optional Thin Framework Enrichers (`sdks/`)** — ~150–250 line zero-lock-in plugins (`oxiscope-rails`, `@oxiscope/otel`) that hook into standard OpenTelemetry `SpanProcessor`s or Sentry SDKs to emit clean `in_app` multi-frame call stacks, runtime allocation deltas, and canonical category hints.

---

## 1. Canonical Semantic Attributes & Conventions

| Signal | Canonical Attribute / Convention | Accepted Aliases Normalized at Ingest | Notes |
| :--- | :--- | :--- | :--- |
| **Span Category** | `oxiscope.category` (`mw` \| `db` \| `cache` \| `http` \| `view` \| `app`) | `op` prefixes (`middleware.*`, `db*`, `cache*`, `http.client`, `template.render_partial`, `template.render_collection`, `template.render_layout`, `db.orm.instantiate`, `rsc.*`) + `Rack::` / `ActionDispatch::` / `nextjs.` / `instantiation.active_record` | Controls breakdown buckets (`db_us`, `cache_us`, `http_us`, `view_us`, `app_us`) and automatic middleware collapsing (`mw`) in aggregate traces |
| **SQL Query Text** | `db.query.text` (OTel SemConv) or `db.statement` | Span `description` when `db.sql*` / `db.query` / `db.prisma` / relational `db.system` | Normalized into fingerprints for N+1 detection and SQL rollups (`instantiation.active_record` / `db.orm.*` excluded from SQL text normalization) |
| **Multi-Frame SQL / IO Stack** | `code.stacktrace` (newline-separated `file:line in func`) or `call_stack` array | `code.filepath` + `code.lineno` + `code.function` single-frame fallback | First frame populates `source_location`; full stack is preserved in SQL rollups and aggregate trace nodes |
| **Runtime Allocations** | `oxiscope.allocations` (span attr, tag, `trace.data`, or `measurements["oxiscope.allocations"]`) | `code.allocations`, `process.runtime.gc.allocations`, `memory.allocated_objects`, `ruby.allocations`, `ruby_allocations` | Extracted uniformly across Sentry v1 envelopes, Sentry Span v2, and OTLP `/v1/traces` |
| **Endpoint Segment** | `oxiscope.segment` tag/attr or `<oxiscope-segment>VALUE</oxiscope-segment>` | `segment`, legacy `<sk-segment>VALUE</sk-segment>`, `http.response.content_type`, `graphql:*` (`json`), error status (`error`), job ops (`job`) | Drives `<segment>` rollups (`json`, `html`, `error`, `job`, `browser`, `rpc`) |
| **GraphQL Operation** | `graphql.operation.name` & `graphql.document` | `graphql.execute_query` span description, Sentry `contexts.graphql` | Promotes endpoint transaction name to `graphql:<OperationName>` (or `graphql:[anonymous]`) |

---

## 2. Official Reference Thin Enrichers

### Ruby / Rails: `sdks/ruby/oxiscope-rails` (`oxiscope-rails`)
- Zero mandatory runtime gem dependencies; works alongside **`sentry-ruby` / `sentry-rails`** and/or **`opentelemetry-sdk`**.
- Registers `Oxiscope::Rails::RackMiddleware` (captures `oxiscope.allocations`, `oxiscope.gc_time_ms`, `http.response.content_type`, `http.route`, and `oxiscope.handler` even when exceptions occur) and `ActiveSupport::Notifications` SQL call-stack enrichment plus five opt-in span subscribers (`template.render_partial`, `template.render_collection`, `template.render_layout`, `db.orm.instantiate`, and `middleware.rack` via `OXISCOPE_CAPTURE_*` and `OXISCOPE_*_THRESHOLD_MS`).
- Provides `Oxiscope::Rails::OtelSpanProcessor` for pure OpenTelemetry setups, plus `Oxiscope::Rails.trace_middleware` and `Oxiscope::Rails.trace_graphql`.

### Node.js / Next.js / Edge: `sdks/js/oxiscope-otel` (`@oxiscope/otel`)
- Zero-dependency ESM + `.d.ts` OpenTelemetry `SpanProcessor`.
- Edge-runtime safe (`typeof process.cwd === "function"` guarded).
- Automatically attaches cleaned V8 `in_app` multi-frame `code.stacktrace` (stripping `node_modules/`, `.next/`, `node:internal`, `@opentelemetry/`, `@sentry/`, `webpack-internal:///`), canonical `oxiscope.category`, and `next.route` -> `http.route` promotion on `onStart`.

---

## 3. Writing a Thin Enricher for Another Framework (Python, Go, Rust)

Any new framework adapter only needs ~100 lines inside your OTel `SpanProcessor.on_start`:
1. Filter stack frames outside your application root (e.g. site-packages, stdlib, SDK wrappers) and set `code.stacktrace` + top-frame `code.filepath` / `code.lineno` / `code.function` on `db` / `http` / `cache` spans.
2. Tag framework middleware wrappers with `oxiscope.category = "mw"` so aggregate trees collapse them cleanly.
3. Attach runtime object/byte allocation deltas as integer `oxiscope.allocations` and optional sub-channel tags as `oxiscope.segment`.
4. Send standard OTLP Protobuf/JSON to `/v1/traces` — Oxiscope ingests, aggregates, and exposes everything through the same Web UI, `oxi` CLI, and `/mcp` tools.
