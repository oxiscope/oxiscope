# Skylight Parity, Call-Stack Profiling, and NSH Studio

This document explains how Oxiscope reproduces (and goes beyond) Skylight's SQL attribution and call-stack visibility using standard **Sentry** and **OpenTelemetry** protocols, and how human operators inspect that data via the cross-platform **Native Shell (`nsh`) Studio** (`apps/oxiscope-app/`).

---

## 1. Skylight vs Sentry vs OpenTelemetry Comparison

| Capability | Skylight (Proprietary) | Sentry Standard + Oxiscope Extensions | OpenTelemetry (OTLP) + Oxiscope |
| :--- | :--- | :--- | :--- |
| **Per-Request Breakdown** | View / DB / HTTP / App buckets + collapsed sequence | `transactions` envelope item with `op` (`db.*`, `view.*`, `http.*`) + server computes **Event Sequence** (`count` collapsing repeated identical calls) | OTLP `spans` (`SPAN_KIND_*`, `db.system`, `http.request.method`, nested `parent_span_id`) normalized into the same transaction & Event Sequence model |
| **SQL Attribution (Single Line)** | Exact `file:line:in \`method\`` next to each query | Official `sentry-rails`: `config.rails.enable_db_query_source = true` populates `code.filepath` & `code.lineno` (1 frame) | OTel Semantic Conventions: `code.filepath`, `code.lineno`, `code.function` |
| **SQL Multi-Frame Call Stack** | Expandable Rails backtrace (`Presenter -> Service -> Query`) | Custom span data `call_stack: [...]` / `code.stacktrace: "..."` attached via `ActiveSupport::Notifications.subscribe("sql.active_record")` | Standard span attribute `code.stacktrace` (multiline string) or `call_stack` array; `oxi-ingest` parses both automatically |
| **Method-Level Profiling / Flamegraph** | Built-in native extension sampling Ruby methods | Official Sentry **Sample Format v1** (`type: "profile"` envelope item) powered by `stackprof` (`profiles_sample_rate`) or `vernier` | OTLP Profiling (`ProfilesData` spec, still experimental in several SDKs) — Oxiscope stores native Sentry v1 profiles alongside OTLP/Sentry traces |
| **N+1 Automatic Detection** | "Repeated Queries" warning | Automatic `1m` SQL rollup (`apm_sql_rollups_1m`) triggers `performance` issues + `apm_n_plus_one` endpoint with full `call_stack` | Identical SQL rollup & N+1 detection on OTLP `db.statement` spans |
| **Error + Log Correlation** | Not built-in (requires separate tools) | Shared `trace_id` links `event` errors, `transaction` spans, `profile` samples, and `log` items | Shared `trace_id` links OTLP spans, span `exception` events, and `/v1/logs` records |

---

## 2. How Rails (`examples/rails-shop`) Sends Full Skylight-Style Detail

1. **Profiling (`stackprof`)**: `examples/rails-shop/app.rb` enables `config.profiles_sample_rate = 1.0`, `config.project_root`, and `config.app_dirs_pattern`. `sentry-ruby` samples Ruby call stacks at 101 Hz via `StackProf` and emits a compressed `type: "profile"` envelope item alongside the `type: "transaction"` item.
2. **Multi-Frame SQL Call Stacks & Allocations (`oxiscope-rails` / `@oxiscope/otel`)**: Because upstream SDKs capture at most a single caller frame, our thin optional enrichers (`sdks/ruby/oxiscope-rails` for Rails with `sentry-rails` or `opentelemetry-sdk`, and `sdks/js/oxiscope-otel` for Node.js/Next.js) attach up to 8 cleaned application frames into `code.stacktrace` alongside canonical `oxiscope.allocations` and `oxiscope.category` attributes. See [Canonical Telemetry Contract & Thin Framework Enrichers](semantic-conventions-and-enrichers.md).
3. **Oxiscope Ingestion & Aggregation (`v6`)**:
   - `oxi-ingest` decodes `profile` items (`ExtractedProfile`), computes leaf-to-root `self_samples`, `total_samples`, and `top_functions`, and parses `call_stack` / `code.stacktrace` from both Sentry and OTLP spans.
   - `oxi-catalog` stores Zstd-compressed profiles in `apm_profiles` (`schema_version = 6`), persists `call_stack_json` on `apm_sql_rollups_1m`, guarantees exemplar trace sampling whenever a transaction carries a profile (`sample_reason = "profiled"`), and collapses consecutive repeated spans into `event_sequence`.

---

## 3. Human UI (NSH Studio) vs Agent Interfaces

Oxiscope separates human exploration from AI-agent automation:

- **AI Agents (`oxi` CLI, JSON REST API, MCP)**: Structured `--format json` / `--format md`, `oxi diagnose`, `oxi issue context`, `oxi trace`, and stdio MCP (`oxi mcp`).
- **Human Engineers (`apps/oxiscope-app/` powered by Native Shell `nsh`)**:
  Single TSX codebase compiled to both:
  1. **Web WASM + JS (`/ui/`)** served directly by `oxiscope serve --ui-dir ...`
  2. **Native Desktop App (`Oxiscope.app` on macOS, Linux GTK, Windows Win32)** with deep-link support (`oxiscope://connect?url=...&token=...`)

### Build, Test, Package, and Serve Commands

```sh
# 1. Type-check, test headless UI flows, and package Web + macOS bundles
nsh check apps/oxiscope-app
nsh test apps/oxiscope-app
nsh package apps/oxiscope-app --target web --out apps/oxiscope-app/.nsh/out
nsh package apps/oxiscope-app --target macos --out apps/oxiscope-app/.nsh/out

# 2. Build release binary and run Oxiscope server with embedded Web UI
cargo build --release --locked -p oxi-server --bin oxiscope
./target/release/oxiscope --data-dir target/poc-demo-data --host 127.0.0.1 --port 8080 \
  serve --apm-flush-ms 250 --ui-dir apps/oxiscope-app/.nsh/out/Oxiscope

# 3. Seed Rails StackProf + multi-frame SQL + OTLP Node/Next.js + Logs POC data
(cd examples/rails-shop && OXISCOPE_URL=http://127.0.0.1:8080 OXISCOPE_DATA_DIR=../../target/poc-demo-data \
  bundle exec ruby seed_poc_demo.rb)

# 4. Open Web Studio (token printed by `oxiscope config`)
# http://127.0.0.1:8080/ui/#token=<API_TOKEN>

# 5. Or launch the Native macOS Desktop Studio directly via URL scheme:
open apps/oxiscope-app/.nsh/out/Oxiscope.app
open "oxiscope://connect?url=http%3A%2F%2F127.0.0.1%3A8080&token=<API_TOKEN>"
```
