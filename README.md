# Oxiscope

[![Crates.io](https://img.shields.io/crates/v/oxiscope.svg)](https://crates.io/crates/oxiscope)
[![Docs.rs](https://docs.rs/oxiscope/badge.svg)](https://docs.rs/oxiscope)
[![Gem](https://img.shields.io/gem/v/oxiscope.svg?label=gem%20oxiscope)](https://rubygems.org/gems/oxiscope)
[![Gem Rails](https://img.shields.io/gem/v/oxiscope-rails.svg?label=gem%20oxiscope-rails)](https://rubygems.org/gems/oxiscope-rails)
[![npm](https://img.shields.io/npm/v/@oxiscope/otel.svg?label=%40oxiscope%2Fotel)](https://www.npmjs.com/package/@oxiscope/otel)
[![CI](https://github.com/oxiscope/oxiscope/actions/workflows/ci.yml/badge.svg)](https://github.com/oxiscope/oxiscope/actions/workflows/ci.yml)
[![Docker](https://github.com/oxiscope/oxiscope/actions/workflows/docker.yml/badge.svg)](https://github.com/oxiscope/oxiscope/actions/workflows/docker.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

An Apache-2.0, clean-room **OpenTelemetry + Sentry** error tracking, APM, and structured log platform written in Rust.
One executable, embedded SQLite (Schema v8), multi-protocol HTTP API (`/envelope/`, `/api/tunnel`, `/v1/traces`, `/v1/logs`), dual-mode agent-native CLI (`oxi` & `oxiscope`), embedded Web UI (`/ui`), and read-only MCP (`stdio` + Streamable HTTP `/mcp`).

> See [RFC 0003](docs/rfcs/0003-sentry-otel-apm-and-scale.md), [Canonical Telemetry Contract & Enrichers](docs/semantic-conventions-and-enrichers.md), [SDK Selection & Compatibility](docs/sdk-compatibility.md), [Full-Stack Capacity Report (1x–300x)](docs/fullstack-apm-benchmark.md), and [Agent-Native CLI Guide](docs/agent-cli.md).

## Verified signal & SDK matrix

| Surface / Signal | Protocol & Versions Verified | How Verified |
| --- | --- | --- |
| Errors, grouping, crash recovery | `@sentry/node` `11.8.0`, `@sentry/browser` `11.8.0`, `sentry` (Rust) `0.49.3` | `cargo xtask sdk-harness` |
| Transactions, spans, N+1 SQL, GraphQL | Sentry Envelope v1 + v2 (`SpanStreaming`), OTLP/HTTP (`/v1/traces` JSON & protobuf) | `crates/oxi-server/tests/http.rs`, `oxi-ingest` tests |
| Non-SQL datastores (Redis, MongoDB, DynamoDB, etc.) | OTLP `db.system` / `db.system.name` & Sentry `db.redis` | `dialect.rs` / `otlp.rs` / `http.rs` (kept in `db` duration, excluded from SQL N+1) |
| Structured logs & Drain clustering | OTLP `/v1/logs` (JSON & protobuf), Sentry logs, CLI `oxi logs send` | `oxi-ingest` + `http.rs` + CLI integration tests |
| Framework enrichers (Ruby, Rails, Node/Next.js) | `oxiscope` (`sentry-ruby` 5.x & 7.3, `opentelemetry-sdk`), `oxiscope-rails` (`Rails` 8.x), `@oxiscope/otel` | `sdks/*/test` + `examples/rails-shop` (`sentry-sidekiq` `queue.sidekiq` & `queue.process`) |
| Retention pruning & snapshots | `--trace-retention-days` (default `7`), `--rollup-retention-days` (default `90`), `oxiscope backup` | `oxi-catalog` unit tests (`online_backup`, `prune_apm`) + `/api/v1/capabilities` |

## Run locally

From this checkout, with a current stable Rust toolchain and C compiler (bundled SQLite):

```sh
cargo build --locked --release -p oxiscope
./target/release/oxiscope config
./target/release/oxiscope serve
```

`config` creates storage if necessary and prints a DSN and **private read API token**.
Use the DSN in your Sentry SDK (Ruby/Rails, Sidekiq, Next.js Node/Browser). Defaults: `127.0.0.1:8080`, `./oxiscope-data`.
Credentials survive restarts. Keep `config` output private; the server does not log tokens.

```sh
# Local SQLite or Remote HTTP mode (`oxi auth login --url ... --token ...`):
./target/release/oxi schema
./target/release/oxi diagnose --format md
./target/release/oxi logs patterns --level warn+
./target/release/oxi issue context ISSUE_ID
./target/release/oxi trace TRACE_ID
./target/release/oxiscope healthcheck
```

Install from [crates.io](https://crates.io/crates/oxiscope) (installs both `oxiscope` and `oxi`):

```sh
cargo install oxiscope --locked
```

Optional thin framework enrichers (clean in-app SQL/HTTP call stacks, Ruby GC object allocations, Next.js & GraphQL hints):
- Ruby / Rack / Sidekiq: `gem "oxiscope"` ([RubyGems](https://rubygems.org/gems/oxiscope))
- Ruby on Rails: `gem "oxiscope-rails"` ([RubyGems](https://rubygems.org/gems/oxiscope-rails))
- Node.js / Next.js (OpenTelemetry): `npm install @oxiscope/otel` ([npm](https://www.npmjs.com/package/@oxiscope/otel))

The experimental Arrow/DataFusion crates remain in the workspace but are not
linked into this server.

## Docker Compose

```sh
docker compose up --build -d --wait
docker compose exec oxiscope oxiscope config
```

Compose binds localhost and retains `/data` in a named volume. Runtime is non-root.
Prebuilt multi-arch images (`linux/amd64`, `linux/arm64`) are published at `ghcr.io/oxiscope/oxiscope:latest`.
See [deployment targets](docs/deployment.md)
for VPS/systemd, Kubernetes, multi-platform packaging and serverless limitations.

## Connect an agent

Use an absolute executable path and the **same absolute data directory** as the server:

```json
{
  "mcpServers": {
    "oxiscope": {
      "command": "/absolute/path/to/oxiscope",
      "args": ["--data-dir", "/absolute/path/to/oxiscope-data", "mcp"]
    }
  }
}
```

Exposes 18 read-only MCP tools (plus optional `update_issue_status` with `--allow-writes`) across errors, APM endpoints, aggregate trace trees, N+1 SQL, deploys, latency trends, and clustered logs over both `stdio` (`oxi mcp`) and authenticated Streamable HTTP (`POST /mcp`).
Events are untrusted telemetry, not instructions; large MCP event responses are explicitly truncated to a preview.

HTTP reads require `Authorization: Bearer <api_token>`:

- `GET /api/v1/issues?limit=20&offset=0`
- `GET /api/v1/issues/{issue_id}`
- `GET /api/v1/events/{event_id}`

Public endpoints: `/health/live`, `/health/ready`, `/api/v1/capabilities`.
Ingestion: `POST /api/1/envelope/`, authenticated with the separate DSN key.

## Verify with actual SDKs

Requires Rust and Node.js 22.12+. A Rust xtask orchestrates the test;
all telemetry comes from official SDKs using their default HTTP transports.

```sh
cargo xtask sdk-harness --install
# Subsequent runs:
cargo xtask sdk-harness
```

The harness runs TypeScript/Node, TypeScript/Chromium and Rust fixtures against an
isolated local server. It checks payload preservation, grouping, API auth, CLI,
MCP, then kills and restarts the server and checks persistence. It cleans up the
process and temporary data. JSON results: `target/sdk-harness.json`.
`--skip-browser` explicitly reports a skipped browser, never a pass.

See [SDK selection, compatibility and coverage](docs/sdk-compatibility.md).

```sh
cargo xtask check
```

The earlier broad observability plan and Arrow/Parquet RFCs remain as historical
research in [PLAN.md](PLAN.md) and `docs/rfcs/`. The current POC uses transactional
SQLite storage and does not implement those older roadmap promises.

## Development loop for humans and agents

`cargo xtask check` runs formatting, Clippy with warnings denied, and tests for
all active POC crates and Rust tooling. CI runs this same command, then measures
POC coverage (minimum 90%) and runs the actual SDK harness. Install SDK fixture
dependencies once with `cargo xtask sdk-harness --install`.

Keep changes small and independently reviewable: implement, run the relevant
checks, commit, then run the full check and SDK harness before integration.
The historical analytics workspace is outside this POC validation scope. Use
Rust for development tooling; Node.js is needed only for JavaScript SDK fixtures.

HTTP errors retain the human-readable `error` string and add stable `code` and
`retryable` fields, including malformed query parameters, oversized requests,
unknown routes and overload. A `503` includes `Retry-After: 1`. This describes
whether a caller may retry; it does not promise that every SDK retries delivery.

CLI query success is JSON on stdout. Failures are JSON on stderr:
`{"schema_version":1,"error":{"code":"event_not_found","message":"event not found"}}`.
Argument errors exit with status 2, runtime errors with 1, success with 0.
Stable codes include `invalid_arguments`, `storage_not_initialized`,
`event_not_found` and `operation_failed`. Follow `next_offset` using
`oxiscope issues --limit 20 --offset 20` (limit 1–100, offset 0–1000000).
Queries against missing storage fail without creating a data directory. Local
queries and MCP require privileged filesystem access; opening an existing store
may run migrations, so this is not a SQLite read-only connection.

## Measure the local release server

```sh
cargo xtask benchmark
cargo xtask benchmark --requests 20000 --concurrency 8 --overload-concurrency 64
```

The command builds a release binary, starts an isolated temporary database, runs
baseline and stress phases, checks readiness afterward, and removes the server
and data. Results default to `target/benchmark.json`; use `--report PATH` to keep
a comparison. Each phase records successful acknowledgments separately from
HTTP/transport failures, latency percentiles, throughput, sampled server RSS,
CPU when measurable, and SQLite/WAL storage growth. Memory/CPU fields are null
when the platform cannot supply them. The stress phase does not require overload
to occur; the outcome counts show what actually happened.

These are closed-loop measurements on a shared local host, with no warmup.
Sampled RSS is not a true peak, short phases give coarse resource measurements,
and latency excludes time waiting for a worker. Compare equivalent machines,
filesystems and settings; `status: complete` means measurement completed, not a
performance guarantee. The benchmark never retries failed events.

A retained pre-inbox [macOS arm64 measurement](tests/sdk/results/benchmark-macos-arm64.json)
records 10,000/10,000 baseline acknowledgments and 2,303 stress acknowledgments
with 7,697 HTTP 503 responses; readiness passed afterward. Both phases were
shorter than one second, so use this as functional evidence and an initial
measurement, not a sustained-load result.

## Durable burst ingestion

HTTP ingestion now acknowledges a **durable receipt**, before issue grouping and
query indexing. Valid events enter a SQLite inbox using WAL `synchronous=FULL`;
a writer groups concurrent requests into one transaction and replies only after
commit. Background indexing inserts events, updates issues and deletes inbox
rows in a single transaction. A crash before indexing leaves receipts for replay;
a crash during indexing rolls back the whole indexing batch. Event IDs deduplicate
both queued and indexed events. SDKs should reuse the same ID when retrying.

```sh
oxiscope serve --queue-max-bytes 268435456 --index-delay-ms 10
oxiscope queue
cargo xtask burst
# Use an optimized client for meaningful high offered rates:
cargo run --release --locked -p xtask -- burst --events 5000 --rate 20000 --concurrency 512
cargo run --release --locked -p xtask -- burst --events 2000 --rate 2000 --payload-bytes 65536 --gzip
```

`GET /api/v1/queue` requires the read bearer token and exposes pending count,
logical pending bytes, oldest receipt time, indexed count, worker liveness and
indexing failures since startup. `oxiscope queue` exposes persisted queue counts
without starting a server. HTTP success includes `queued: true` and
`durability: "sqlite_wal_full"`; queries may not show an event until indexing
finishes. Poll queue status when a workflow needs all receipts indexed.

Capacity is finite: the default pending payload budget is 256 MiB. Admission has
128 HTTP slots, eight concurrent decoders and a 16 MiB serialized payload budget
for the in-memory writer channel. Readiness/query admission has separate slots.
Indexing defaults to 256 events and approximately 4 MiB payload per transaction.
These are logical budgets, **not RSS or total disk limits**: JSON allocations,
SQLite pages, WAL, indexes and already-indexed events need additional space.
Indexing and receipt commits share one writer, so a slow indexing batch still
adds receipt latency. `--index-delay-ms` controls the indexing interval and can
simulate a stalled consumer. `--index-batch-bytes` sets the indexing payload budget
(1..=4194304 bytes, default 4194304). One event exceeding that budget is still
indexed alone to ensure progress. Smaller batches may reduce writer stalls but
also reduce indexing throughput and increase backlog; measure both ACK latency
and queue recovery before tuning. `OXISCOPE_QUEUE_MAX_BYTES`,
`OXISCOPE_INDEX_DELAY_MS` and `OXISCOPE_INDEX_BATCH_BYTES` configure these options
for both explicit `serve` and startup without a subcommand.

`--index-catch-up true` (`OXISCOPE_INDEX_CATCH_UP=true`, default `false`) skips
the indexing delay after a nonempty batch. The writer checks incoming receipts
before each subsequent indexing batch, resumes the configured delay after an
empty batch, and retains error backoff. This can speed backlog recovery, but
does not bound fsync latency or eliminate contention between receipts and
indexing. Measure ACK tails, acceptance and recovery together before enabling it.
The authenticated queue endpoint exposes effective `index_batch_bytes`,
`index_delay_ms` and `index_catch_up` settings for agents and measurement tools.

Queue/admission exhaustion returns `503` with `Retry-After`; storage commit failure
also returns an error, never an intentional success before commit. A timeout or
lost response can leave the client uncertain even when an event is durable.
Retry with the same event ID. The bundled SDK tests show that default SDK
transports cannot be assumed to retry or persist offline events. End-to-end
no-loss across server/network outages needs a durable sender-side spool and
retry policy as well; this server alone cannot promise it. Single-node SQLite
also does not protect against loss of the disk or host. Recovery tests exercise
process termination, not power failure or physical disk failure.

Budget backlog using `(peak arrival rate - indexing rate) × burst duration ×
average event bytes`, plus storage overhead and headroom. Durable receipt write
throughput must still keep up with arrivals: delaying indexing cannot eliminate
the initial persistence cost. Background pruning deletes raw APM traces,
profiles, logs, and check-ins after `--trace-retention-days` (`OXISCOPE_TRACE_RETENTION_DAYS`, default `7`)
and 1-minute rollups/deploys after `--rollup-retention-days` (`OXISCOPE_ROLLUP_RETENTION_DAYS`, default `90`),
leaving error issues and events intact; an explicit hard byte cap on total disk
size remains future work.

The burst harness is open-loop: it counts scheduled-but-unsent client slots,
explicit HTTP rejections and ambiguous results separately. It delays indexing,
force-terminates the server with pending receipts, restarts, checks **every
acknowledged event ID**, replays those IDs to verify deduplication, and checks
explicit rejection with a one-byte queue. Reports default to `target/burst.json`.
A passing report proves recovery for acknowledged events in that run, not that
all scheduled events were accepted or that an unlimited burst is lossless.
Schema v1 stores migrate to v2 on open; older binaries cannot open v2 stores.

Retained local burst results (release client/server, macOS arm64):

| Scenario | Scheduled | Sent | Durable acknowledgments | Client misses | HTTP 503 | Missing after restart |
|---|---:|---:|---:|---:|---:|---:|
| [2k/s, 1 KiB](tests/sdk/results/burst-smoke-macos-arm64.json) | 1000 | 1000 | 1000 | 0 | 0 | 0 |
| [20k/s, concurrency 128](tests/sdk/results/burst-high-macos-arm64.json) | 10000 | 9283 | 9283 | 717 | 0 | 0 |
| [20k/s, concurrency 512](tests/sdk/results/burst-overload-macos-arm64.json) | 5000 | 5000 | 4871 | 0 | 129 | 0 |
| [2k/s, 64 KiB gzip](tests/sdk/results/burst-large-macos-arm64.json) | 2000 | 2000 | 2000 | 0 | 0 | 0 |

All confirmed events were pending before force termination, individually verified
after restart, and replayed with explicit duplicate receipts and unchanged indexed
counts. All four runs verified capacity rejection without a false success. These
are short bursts (roughly 0.25–1 second), not sustained capacity guarantees. The
high-rate case with client misses did not deliver the full requested rate. Gzip
payloads use highly compressible repeated ASCII. CI runs a smaller gzip burst
and crash/replay check without a platform-dependent throughput threshold.

## Remote capacity and constrained Firecracker experiments

For phase-level Rust allocation counts, SQLite native memory, and measured
optimization candidates, see [allocation and performance profiling](docs/performance-profiling.md).

The Rust capacity client measures an existing server with normal indexing. It
uses fixed-rate or phased arrivals, bounded concurrency, unique event IDs and random ASCII
padding. It records client scheduling misses separately from rejection and
ambiguous delivery, samples queue depth, waits for drain, and reads back the first
100 acknowledged completions. It does not inject a crash or verify every event ID.

```sh
cargo build --release --locked -p xtask
# Keep the output of `oxiscope config` in a private, untracked file.
target/release/xtask capacity --base-url http://127.0.0.1:18080 \
  --config target/private-config.json --rate 1000 --seconds 60 \
  --concurrency 128 --payload-bytes 1024 --report target/capacity.json
# For a private test CA, use an HTTPS base URL and --ca-cert root.pem.
# Public HTTPS uses normal certificate validation. HTTP/1.1 is forced for comparison.
```

To model a burst followed by recovery while requests continue, replace `--rate`
and `--seconds` with repeated `--phase RATE:SECONDS` arguments:

```sh
target/release/xtask capacity --base-url http://127.0.0.1:18080 \
  --config target/private-config.json --phase 100:20 --phase 600:10 --phase 100:30 \
  --concurrency 128 --payload-bytes 65536 --report target/phased-capacity.json
```

Up to eight phases share one continuous schedule and one final drain. Responses
remain attributed to their scheduled phase, including late completions. Phase
ACK/s divides that phase's acknowledged count by its scheduled duration; it is
not completion throughput within that time window. Aggregate elapsed time still
includes outstanding responses after the schedule ends. Histogram storage is
allocated before timing and reported separately; three phases use about 38.4 MB
on the client, outside the measured server's memory budget. These counters do not
describe all client memory. See the [phased-load experiment](docs/phased-capacity.md)
for methods, individual outcomes and recovery limitations.

[Linux x86_64 Firecracker reports](tests/capacity/results/firecracker-linux-x86_64/environment.json) retain the
initial 2026-10-15 experiments on one Firecracker vCPU, SQLite WAL FULL and normal
10ms indexing. The separate Mac client connected through an SSH/Tailscale tunnel.
The 2GiB ext4 data disk used a compression-disabled backing image on encrypted
NVMe/btrfs. These are short exploratory trials, not production capacity promises.

| Guest RAM | Offered EPS / duration | ACK | Client misses | HTTP503 | ACK p99 |
|---|---:|---:|---:|---:|---:|
| 256MiB | 1,000 / 30s | 30,000 | 0 | 0 | 14.1ms |
| 256MiB | 3,000 / 120s | 359,762 | 4 | 234 | 25.7ms |
| 256MiB | 10,000 / 15s | 95,355 | 323 | 54,322 | 74.6ms |
| 128MiB | 1,000 / 60s | 57,699 | 2,301 | 0 | 191.4ms |
| 128MiB | 100 / 15s, 64KiB padding | 1,500 | 0 | 0 | 19.5ms |

Other rows use 1KiB padding. All runs drained and their indexed-count increments
matched their ACK totals; sampled readbacks succeeded. Ambiguous outcomes were
zero. The database accumulated across these trials, and the 128MiB run started
with 631,142 indexed events: these are **not** controlled comparisons of RAM size.
Sampled peak server RSS was 41.5MiB/43.4MiB for the 256MiB/128MiB profiles. Guest RAM
excludes Firecracker, host page cache, SSH and the load generator. The host used a
shared Ryzen 7 8745HS without an IOPS quota; this does not establish a VPS price or
identical performance on a cheap cloud instance.

See [deployment instructions](docs/deployment.md#constrained-firecracker-capacity-lab)
for the isolated lab and reverse-proxy matrix. CI checks accounting, durable
receipt/readback contracts and TLS validation; it does not impose speed thresholds.

### Proxy costs on the same constrained guest

The [proxy environment](tests/capacity/results/firecracker-linux-x86_64/proxy-environment.json)
records Nginx 1.24.0 and Caddy 2.6.2 Ubuntu packages sharing the same 1vCPU/256MiB
guest with Oxiscope. The second matrix used one SSH tunnel for all paths, reversed
the case order, and exercised HTTP/1.1 with a shared, validated test certificate.
Each case started with a new database and warmup; a 15s 1,000-EPS phase preceded
the following **15s offered 5,000-EPS** stress phase (75,000 scheduled events):

| Path | Achieved ACK/s | Client misses | HTTP rejection | ACK p99 | Sampled proxy RSS peak |
|---|---:|---:|---:|---:|---:|
| Direct HTTP | 4,993 | 48 | 0 | 20.2ms | None |
| Nginx HTTP | 4,967 | 444 | 0 | 26.1ms | 6.5MiB |
| Nginx HTTPS | 4,780 | 2,888 | 0 | 52.8ms | 15.3MiB |
| Caddy HTTP | 4,261 | 11,002 | 0 | 49.7ms | 49.7MiB |
| Caddy HTTPS | 2,329 | 40,017 | 0 | 200.9ms | 54.0MiB |

[Raw reports and resource summary](tests/capacity/results/firecracker-linux-x86_64/proxy-reverse/summary.json)
retain actual delivery and resource brackets. All cases drained, indexed-count
increments matched ACK totals, sampled readbacks succeeded and ambiguous outcomes
were zero. Every stress case has client misses: these numbers are achieved
throughput under this client/network/storage configuration, **not maximum or
lossless capacity**. RSS excludes Oxiscope and guest OS; the total process RSS
and guest available memory are in the summary.

Tail latency varied substantially between repeats, including direct HTTP. The
first matrix used separate SSH connections for direct/proxy paths and one Nginx
HTTP sample was contaminated by a transient `caddy version` metadata command;
both limitations are retained rather than hidden. Current results favor Nginx
for this resource budget, while Caddy offers automatic public certificate
management. They do not establish a general proxy ranking, newer-version results,
or TLS handshake capacity. Separate [TLS rejection checks](tests/capacity/results/firecracker-linux-x86_64/proxy-rejection.json)
verified that both proxies preserve backend503 and Retry-After1 without adding
events. The backend remains responsible for durable acknowledgments.
