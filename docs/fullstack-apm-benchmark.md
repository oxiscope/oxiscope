# Full-Stack OTel + Sentry Open-Loop Capacity & E2E Report (`flagship` 1x → 300x)

Measured on `2026-12-06 UTC` (`2026-12-05` local) against release builds of `oxiscope` and `xtask apm-bench` on `flagship`.

## Environment & Binary Provenance

- **Host**: `Linux 7.2.15-1-omarchy x86_64`
- **CPU**: `AMD RYZEN AI MAX+ 395 w/ Radeon 8060S` (32 logical CPUs)
- **Storage**: NVMe `btrfs` (`chattr +C` No-CoW/No-Compression applied to benchmark `nvme-data`)
- **`oxiscope` SHA-256**: `15eb038edf94af1ffc785a14923d88038b9402aa0265c678cb1b38c72e9bd3e3`
- **`xtask` SHA-256**: `e7285bc59e3874b9eb3439ccd11ffc6dfeea5109729326d2ea5a63740f0a4529`
- **Server flags**: `oxiscope serve --http-slots 4096 --decode-slots 32 --apm-flush-ms 1000 --index-catch-up true`
- **Raw artifacts**: [tests/capacity/results/flagship-fullstack-apm/](../tests/capacity/results/flagship-fullstack-apm/) (see [environment.txt](../tests/capacity/results/flagship-fullstack-apm/environment.txt))

---

## Multi-Protocol Workload Shape (`xtask apm-bench`)

Open-loop scheduled arrivals across **36 distinct endpoints**, **2 releases**, and **1 cron monitor**, exercising every ingest path simultaneously:

- **35%** **Rails 8 Web** (`sentry.ruby.rails`, `http.server`, 10 spans) + periodic Sentry Release Health `sessions`
- **10%** **Rails 8 Heavy Gzipped N+1** (`http.server`, 90 SQL spans, gzip-compressed envelope)
- **15%** **Sidekiq 8 Workers** (`queue.sidekiq`, 6 spans) + periodic Cron Monitor `check_in`
- **20%** **Next.js 15 Server** (`sentry.javascript.node`, **Sentry v11 SpanStreaming v2** `"type": "span"` + `span.v2+json`)
- **10%** **Next.js 15 Browser** (`sentry.javascript.browser`, `pageload`, **via `POST /api/tunnel`** + `session`)
- **10%** **Native OpenTelemetry OTLP/HTTP** (`application/x-protobuf` via `POST /v1/traces`)
- **0.2%** (`error_every: 500`) durable error `event` envelopes through SQLite WAL `synchronous=FULL` `inbox`
- **Concurrent dashboard reader**: polls `endpoints`, `n-plus-one`, `issues?category=performance`, and `releases` every 500 ms throughout each tier

Baseline reference: **1x = 130,000,000 requests/month = 50.15 RPS sustained**.

---

## Measured Capacity Results

| Scenario | Scheduled RPS / Dur | Equivalent Monthly Req | Achieved RPS | Ack / Sched | Miss / 429 / 503 | ACK p50 / p99 | UI Read p99 | Server `VmHWM` | Avg CPU Cores | Data Dir Size |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| [1x Baseline](../tests/capacity/results/flagship-fullstack-apm/fullstack-1x-50rps.json) | 50 / 20s | 129.6M (~1.00x) | 50.04 | 1,000 / 1,000 | 0 / 0 / 0 | 0.7 / 1.4 ms | 1.23 ms | 13.22 MiB | 0.037 | 3.19 MiB |
| [10x](../tests/capacity/results/flagship-fullstack-apm/fullstack-10x-500rps.json) | 500 / 20s | 1.296B (~9.97x) | 499.96 | 10,000 / 10,000 | 0 / 0 / 0 | 0.2 / 0.4 ms | 0.85 ms | 13.40 MiB | 0.057 | 4.80 MiB |
| [100x Target](../tests/capacity/results/flagship-fullstack-apm/fullstack-100x-5050rps.json) | 5,050 / 30s | 13.09B (~100.69x) | 5,047.34 | 151,500 / 151,500 | 0 / 0 / 0 | 0.2 / 0.5 ms | 0.63 ms | 23.74 MiB | 0.565 | 6.54 MiB |
| [300x Peak](../tests/capacity/results/flagship-fullstack-apm/fullstack-300x-15000rps.json) | 15,000 / 15s | 38.88B (~299.08x) | 14,976.21 | 225,000 / 225,000 | 0 / 0 / 0 | 0.3 / 0.4 ms | 0.55 ms | 34.08 MiB | 2.055 | 6.66 MiB |

### Exact Data Reconciliation (Verified on All 4 Runs)

Every tier passed all reconciliation checks with zero dropped events:

- `tx_match: true` (`reconciled_transactions == acknowledged_transactions`), `error_match: true` (`indexed_error_delta == acknowledged_errors`), `endpoint_rows: 36`, `release_rows: 2`, `monitor_rows: 1`.
- At **100x** (`5,050 RPS × 30s`), Oxiscope ingested **903.59 MiB** decoded telemetry (**471.98 MiB** on wire), reconciled **151,197 / 151,197** transactions and **303 / 303** durable error events using **0.565 CPU cores**, **23.74 MiB** `VmHWM`, and **6.54 MiB** disk.
- At **300x** (`15,000 RPS × 15s`), Oxiscope ingested **1,343.07 MiB** decoded telemetry (**700.81 MiB** on wire), reconciled **224,550 / 224,550** transactions and **450 / 450** durable error events using **2.055 CPU cores**, **34.08 MiB** `VmHWM`, and **6.66 MiB** disk, while live dashboard reads held **0.55 ms p99** with `0` errors.

---

## Real-Framework E2E Verification Suites

Two runnable example apps verify genuine official SDK wire output against a live `oxiscope serve` process:

1. **Rails 8.1 + Sidekiq 8.1 + Redis + `sentry-ruby`/`sentry-rails`/`sentry-sidekiq` 5.28.1**:
   ```bash
   cd examples/rails-shop && bundle exec ruby verify_e2e.rb
   ```
   Verifies SQLite WAL transactions, N+1 detection & automatic Performance Issue creation, Sidekiq background job tracing, Cron Check-Ins (`Sentry::Cron::MonitorCheckIns`), Release Health Sessions, `trace_id` error linking, issue resolve + regression reopening, Slack-compatible `--alert-webhook-url` delivery, and `/ui` HTML asset check.

2. **Next.js 15.5 App Router + `@sentry/node` 11.8 + `@sentry/browser` 11.8 + OTLP + Playwright**:
   ```bash
   cd examples/nextjs-web && npx next build && node verify_e2e.mjs
   ```
   Verifies Sentry v11 SpanStreaming v2 server transactions, Next.js `/monitoring` → Oxiscope `/api/tunnel` browser telemetry with real headless Chromium (`Pageload`, `ui.*`, session delivery), native OTLP Protobuf & JSON traces with nested spans (`parentSpanId`), OTLP exception events, `trace_id` cross-signal linking, issue regression lifecycle, and webhook delivery.

---

## Honest Scope & Limitations

1. **Same-host loopback**: `xtask` and `oxiscope` shared `flagship`'s 32-thread host over loopback HTTP/1.1 without TLS termination or WAN packet loss.
2. **Prebuilt templates in `xtask apm-bench`**: The load generator clones pre-serialized/pre-gzipped envelopes and OTLP protobuf blobs instead of executing Ruby/Node SDK serialization on every request; server-side HTTP admission, gzip/envelope/protobuf decoding, SQL normalization, N+1 detection, Apdex/User Misery histograms, Zstd exemplar compression, and SQLite WAL persistence are all live. Real SDK serialization fidelity is covered separately by `examples/rails-shop/verify_e2e.rb`, `examples/nextjs-web/verify_e2e.mjs`, and `cargo xtask sdk-harness`.
3. **Short burst durations (15–30s)**: Validates sustained throughput headroom, zero-miss open-loop admission, and exact rollup/error reconciliation rather than multi-day retention pruning soak.
4. **Durability tradeoff**: Error `event` payloads flush to SQLite WAL `synchronous=FULL` prior to HTTP 200; APM rollups accumulate in lock-sharded `DashMap` buckets and flush every 1s (and on graceful shutdown), trading ≤1s of crash-window APM rollups for 300x+ write efficiency.
