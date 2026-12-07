# Changelog

All notable changes to Oxiscope are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and releases adhere to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
