# Changelog

All notable changes to Oxiscope are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and releases adhere to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.5.2] - 2026-12-12

### Fixed

- **Pre-reserved Master–Detail Split Workspace on Endpoints (`#31`)**: Replaced the single-scroll stacked Endpoints layout on `>= 1080px` viewports with a pre-reserved flush split workspace (left `EndpointsRail` with pinned sort/filter controls + right `WindowOverviewPanel` default, pinned `EndpointDetailStudio` section sub-tabs, and in-pane `TraceStudio` drill-down with `← Back to <endpoint>`) so clicking any endpoint or exemplar trace on long lists (`36+` endpoints) opens immediately inside the viewport without scrolling or column shifts, with a responsive sticky-header Drill-Down fallback on `< 1080px` screens and matching split layout in the embedded fallback `ui.html`.

### Changed

- **Daily-operations 2-row UI header**: Removed static framework/license badges from the top bar in favor of operational triage controls: live ingest/worker pipeline health indicator, `Project` and auto-discovered `Environment` switchers, clickable latest `Release` pill (backed by Detected Deploys traffic on the `Releases` tab), Quick Trace/Event ID jump input, segmented time-window selector, `Live` auto-refresh interval toggle, last-synced timestamp, live per-tab counts, and one-click unresolved `Errors` / `Perf` triage chips.

## [0.5.1] - 2026-12-07

### Added

- **Transaction-aware upstream split sampling & `Oxiscope.split_traces_sampler` (`#30`)**:
  - `Oxiscope.config.upstream_traces_sample_rate` (`oxiscope` Ruby) and `upstreamTracesSampleRate` (`createSentrySplitTransport` in `@oxiscope/otel`) now accept 2-argument callables `(headers, transaction)` while preserving 1-argument callables and numeric caps, wrapping Ruby `headers` and `transaction` payloads in a lazy String/Symbol-indifferent `Hash` view so per-op (`contexts.trace.op == "queue.process"`), per-route, and proportional-share rules preserve the primary Sentry stream unchanged.
  - Added `Oxiscope.split_traces_sampler(primary:, oxiscope:)` returning a `sentry-ruby` `traces_sampler` `Proc` that samples at `max(primary, oxiscope)` (falling back to `primary` when Oxiscope is disabled or `OXISCOPE_DSN` is unset) and forwards/rewrites each leg independently of parent frozen head baggage.
  - Formatted `< 0.0001` rewritten `trace.sample_rate` values in plain decimal notation and documented flat cap vs. proportional share behavior across SDK and deployment guides.

## [0.5.0] - 2026-12-07

### Added

- **Full Oxiscope Studio Web UI in container images & release archives (`#28`)**:
  - Upgraded `apps/oxiscope-app` with an interactive **Aggregate Trace** panel (`Full` / `Fastest 10%` / `Slowest 10%` weighted slices, subtree expansion, and `/api/v1/apm/endpoints/trace-node` in-app call-stack & sample inspector) alongside the Stack Flamegraph.
  - Added multi-arch `nsh` Web UI packaging in `Dockerfile` (`OXISCOPE_UI_DIR=/usr/share/oxiscope/ui`) and bundled `ui/` into all prebuilt GitHub Release tarballs with automatic sibling `./ui/` discovery next to the `oxiscope` binary.
  - Exposed `ui_mode` (`bundle` | `embedded`), `ui_version`, and `ui_info` on `GET /api/v1/capabilities`, negotiated precompressed `.br` / `.gz` assets on `/ui/*`, and marked the compiled-in `ui.html` with an explicit `Embedded Fallback UI` banner.
- **Host-authenticated mountable dashboard proxies (`#29`)**:
  - Added `Oxiscope::Web` (aliased as `Oxiscope::Rails::Web`) in `oxiscope` / `oxiscope-rails` (`url` with `OXISCOPE_DSN` origin fallback, `api_token`, `web_allow_writes`) and `createOxiscopeFetchHandler` / `createOxiscopeWebHandler` in `@oxiscope/otel` so Rails, Rack, Sinatra, Hanami, Next.js App Router, Express, and Fastify applications can mount the Oxiscope UI behind their own authentication while keeping `oxiscope serve` on a private network.
  - Added `#nsh-params` (`apiBase`, `uiBase`, `proxyAuth`, `allowWrites`, `project`) support to both Oxiscope Studio and `ui.html`, enforcing a read-only `GET /api/v1/*` allow-list by default, `ingest_key` redaction, `/mcp` and ingest route blocking, a production unmounted `/` guard, same-origin JSON CSRF checks when writes are enabled, and `503` upstream-unreachable isolation.
- **Issue context Markdown debugging fields (`#26`)**:
  - Enriched `oxi issue context <id> --format md` with compact metadata (`project`, `level`, `platform`, `env`, `release`, `server`, `event`, `trace`), sorted tags (capped at 20), `request`, `contexts`, `### Exception` / `### Message`, `### Linked Trace`, and `### Next Commands`, with single-line control-whitespace/backtick sanitization and per-field length bounds.

### Fixed

- **Dynamic SQLite project & rotated-key cache refresh on ingest (`#27`)**: `oxiscope serve` now reloads the SQLite `projects` table on unknown project/key cache misses and on cached-project key mismatches across all 10 ingest routes without lock overhead on cache hits, protected by single-flight coalescing, a 4 reloads/sec rate cap, and a 256-entry hashed negative cache.
- **Exclusive parent span allocation accounting in `oxiscope-rails`**: Excluded `NotificationSubscriber#finish` internal handler observer allocations (such as `extract_in_app_stack`) from enclosing parent view/partial spans.

## [0.4.1] - 2026-12-07

### Fixed

- **Rails engine initializer TSort ordering (`#25`)**: Removed `after:` constraints from `Oxiscope::Rails::Railtie` initializers (`before: :build_middleware_stack` only on `oxiscope_rails.middleware` + `app.config.after_initialize` in `oxiscope_rails.defer_install`) and added `Oxiscope.on_configure` middleware subscriber syncing so Rails `TSort` never pulls `Finisher` (`:setup_main_autoloader`, `:build_middleware_stack`) or `:load_config_initializers` ahead of later railties such as `ViewComponent::Engine`.
- **npm OIDC Trusted Publishing in `release.yml`**: Removed `registry-url` from `actions/setup-node` (avoiding placeholder `NODE_AUTH_TOKEN` overrides), ensured `npm@latest`, and cleared `NODE_AUTH_TOKEN` on `npm publish`.

## [0.4.0] - 2026-12-07

### Added

- **Opt-in Rails view, ORM instantiation, and middleware spans (`#18`)**:
  - Added five opt-in `ActiveSupport::Notifications` subscriber groups in `oxiscope-rails` (all **off by default**) with per-group duration thresholds (`OXISCOPE_CAPTURE_PARTIALS`, `OXISCOPE_CAPTURE_COLLECTIONS`, `OXISCOPE_CAPTURE_LAYOUTS`, `OXISCOPE_CAPTURE_INSTANTIATION`, `OXISCOPE_CAPTURE_MIDDLEWARE` and corresponding `OXISCOPE_*_THRESHOLD_MS` settings in `Oxiscope::Configuration`).
  - Emits canonical spans (`template.render_partial`, `template.render_collection` with `count`/`cache_hits`, `template.render_layout`, `db.orm.instantiate` with `record_count`/`class_name`, and `middleware.rack`) using deferred span creation (unsampled requests and threshold-skipped events never allocate spans or consume `SpanRecorder` capacity), exclusive per-span allocation accounting, and parent reparenting for nested Rails trees (`middleware -> controller -> layout -> template -> collection -> partial -> [SQL, instantiate]`).
  - Subscribes to `process_middleware.action_dispatch` before `:build_middleware_stack` in `Oxiscope::Rails::Railtie` when `capture_middleware` is enabled, filtering pass-through middleware layers by exclusive own duration.
  - Added `OtelSpanProcessor` view/instantiation category tagging without SQL stack walks on ORM instantiation spans, plus universal ingest dialect mapping (`infer_otel_child_op` returning `db.orm.instantiate` for non-SQL `db` spans).

## [0.3.0] - 2026-12-07

### Added

- **Sample-rate weighted rollups (`#12`)**: Extracted client sampling probabilities (`1 / sample_rate`) from Sentry DSC trace headers/attributes and OTLP W3C `tracestate` (`ot=th:...`/`p:...`) and `sampling.probability`, scaling 1m rollups, `LatencyHistogram` buckets, `estimated_count`, `effective_sample_rate`, `sampled_rpm`, and `impact_score` (`PRAGMA user_version = 9`).
- **Unbiased aggregate trace trees (`#20`)**: Persisted Horvitz–Thompson `sample_weight` on sampled trace exemplars with cumulative-weight latency slicing (`full`/`fastest`/`slowest`), per-endpoint baseline fairness, `population_count`, `population_estimated_count`, `weighted_trace_count`, and `sample_reasons` reporting.
- **Unified endpoint naming across OTLP and Sentry (`#21`)**: Extracted dual `(handler_name, route_name)` attributes (`Oxiscope::RackMiddleware` route/controller enrichment + server-side conventions), added per-project `endpoint_naming` (`handler` default | `route`), `PATCH /api/v1/projects/{id}`, CLI `project-update` / `--endpoint-naming`, MCP `endpoint_naming`, and alias resolution.

## [0.2.0] - 2026-12-06

### Added

- **Additive Split Transport (`#13`)**:
  - `oxiscope` (`0.2.0`): Added `Oxiscope::SentrySplitTransport` (selected via `config.transport.transport_class`) with `OXISCOPE_DSN`, `OXISCOPE_UPSTREAM_TRACES_SAMPLE_RATE` (plus deterministic `sample_rand` thinning & `trace.sample_rate` rewrite), and `OXISCOPE_MIRROR_ERRORS`. APM items (`transaction`, `profile`, `span`) route best-effort to Oxiscope without touching primary Sentry error delivery.
  - `@oxiscope/otel` (`0.2.0`): Added zero-dependency `createSentrySplitTransport` helper with matching routing, error isolation, and upstream rate-limit/sample-rate thinning.
- **Durable Error Forwarder (`#14`)**: Backed `--forward-errors-dsn` with the SQLite `forward_outbox` table, exponential backoff on `5xx`/network errors, `Retry-After` & `X-Sentry-Rate-Limits` enforcement on `2xx`/`429`, first-of-streak error logging, and `error_forwarder` counters in `GET /api/v1/queue` (`forwarded`, `retried`, `failed`, `dropped`, `pending`, `pending_bytes`, `rate_limited`). Mirrors `event` envelope items only (when evaluating alongside Sentry without dropping transactions/sessions/check-ins, prefer the SDK split transport).
- **Split-Batch OTLP Trace Assembly (`#15`)**: Added `OtlpTraceAssembler` on the server (`--otlp-trace-idle-ms` / `OXISCOPE_OTLP_TRACE_IDLE_MS`, default `5000`) to reassemble traces split across `BatchSpanProcessor` export requests into one canonical transaction when their root `SERVER`/`CONSUMER` span completes or after the idle window.
- **Exact Per-Thread Ruby Allocations & GC Time (`#19`)**: Added an optional CRuby C extension (`ext/oxiscope_native`) using `RUBY_INTERNAL_EVENT_NEWOBJ` (enabled only while a sampled request/job is active, with automatic no-op fallback on unsupported rubies), per-span `oxiscope.allocations` deltas (`trace_middleware`, `trace_graphql`, `oxiscope-rails` SQL/instantiation subscribers), `oxiscope.allocations_approximate` suppression of false-positive allocation findings, and `GC.stat(:time)` -> `avg_gc_ms` / `breakdown_ms.gc`.

## [0.1.1] - 2026-12-06

### Fixed

- **Zero-overhead SDK fast-path & toggle (`#11`, `#17`)**: Added `OXISCOPE_ENABLED` / `enabled` configuration across `oxiscope`, `oxiscope-rails`, and `@oxiscope/otel`; skipped SQL call-stack walking whenever no active sampled trace/recording span matches; removed the broken OpenTelemetry fallback in `oxiscope-rails` that annotated enclosing spans instead of query spans.
- **OTLP non-SQL datastore classification (`#16`)**: Excluded non-SQL datastores (`redis`, `valkey`, `mongodb`, `dynamodb`, `memcached`, `cassandra`, `elasticsearch`, etc.) via `db.system` / `db.system.name` from SQL normalization and SQL N+1 detection while keeping their latency attributed in the `db` bucket.

### Added

- **Configurable retention (`#23`)**: Added `--trace-retention-days` (`OXISCOPE_TRACE_RETENTION_DAYS`, default `7`) and `--rollup-retention-days` (`OXISCOPE_ROLLUP_RETENTION_DAYS`, default `90`) CLI/env options on `oxiscope serve` and exposed effective values on `GET /api/v1/capabilities`.
- **Documentation & example refresh (`#22`)**: Updated `docs/deployment.md`, `docs/sdk-compatibility.md`, RFC 0003, `README.md`, and `examples/rails-shop` (`sentry-ruby` 7.x compatibility).

## [0.1.0] - 2026-12-06

### Added

- **crates.io distribution (`oxiscope`)**: `cargo install oxiscope` installs both the single-binary collector (`oxiscope`) and dual-mode agent CLI (`oxi`), backed by `oxiscope-ingest`, `oxiscope-catalog`, `oxiscope-mcp`, and `oxiscope-cli`.
- **Single-binary collector (`oxiscope`) & storage engine**: SQLite WAL metadata + Arrow/Parquet WAL/tiering with `>= 90%` workspace line coverage, OTLP HTTP (`protobuf` and `json`), Sentry Envelope v1 ingestion, online verified snapshots (`oxiscope backup` / `oxi backup` via `VACUUM INTO` + `PRAGMA integrity_check`), async upstream error mirroring (`--forward-errors-dsn`), and RFC 2104 HMAC-SHA256 Sentry-compatible alert webhooks (`--alert-webhook-secret`).
- **Deep APM & diagnostics**: Skylight-style aggregate endpoint trace trees (`get_endpoint_detail`, `get_trace_node_detail`), N+1 SQL & repeated child call-site attribution, configurable GC object allocation detection (`oxiscope.allocations`, `--high-allocations-warn` / `--high-allocations-critical`), latency histograms & bucket drill-down, deploy markers (`POST /api/v1/deploys`) with before/after regression trends (`get_latency_trends`), Drain-style log template clustering, and Cron Monitors.
- **Standalone CLI (`oxi`) & 18-tool MCP server**: Dual-mode local/remote CLI (`oxi`) and `rmcp` MCP server (`stdio` + Streamable HTTP `/mcp`) for AI coding agents.
- **Framework enricher SDKs**:
  - `oxiscope` (`0.1.0` RubyGem): framework-free Ruby/Rack/Sidekiq/GraphQL telemetry enricher for `opentelemetry-sdk` and `sentry-ruby`.
  - `oxiscope-rails` (`0.1.0` RubyGem, depends on `oxiscope`): thin Rails `Railtie`, `ActiveSupport::Notifications` SQL/instantiation hooks, and `Rails.event` trace correlation.
  - `@oxiscope/otel` (`0.1.0` npm package): thin OpenTelemetry `SpanProcessor` enricher for Node.js, Next.js, and GraphQL.
- **Container & Kubernetes kits**: Hardened Debian slim `Dockerfile` shipping `oxiscope` + `oxi`, multi-arch GHCR builds (`ghcr.io/oxiscope/oxiscope`), and GKE `asia-east1` single-writer manifests in `deploy/gke/`.
