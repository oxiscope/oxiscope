# Oxiscope

An agent-native error tracking server written in Rust, with Sentry SDK error-event ingestion.
One executable, embedded SQLite, HTTP API, JSON CLI and read-only stdio MCP.
Apache-2.0, retaining the public no-relicense commitment.

**Status: working POC, single project (`1`), single server.** No external database,
Node.js runtime or LLM account is required to run the server. This is not full
Sentry compatibility. Source maps, tracing, structured logs, replay, attachments,
issue state changes and retention automation are not implemented.

## Run locally

From this checkout, with a current stable Rust toolchain and C compiler (bundled SQLite):

```sh
cargo build --locked --release -p oxi-server
./target/release/oxiscope config
./target/release/oxiscope serve
```

`config` creates storage if necessary and prints a DSN and **private read API token**.
Use the DSN in your Sentry SDK. Defaults: `127.0.0.1:8080`, `./oxiscope-data`.
Credentials survive restarts. Keep `config` output private; the server does not log tokens.

```sh
# In a second terminal, same data directory:
./target/release/oxiscope issues
./target/release/oxiscope event EVENT_ID
./target/release/oxiscope healthcheck
```

For an installed command: `cargo install --locked --path crates/oxi-server`.
The experimental Arrow/DataFusion crates remain in the workspace but are not
linked into this server.

## Docker Compose

```sh
docker compose up --build -d --wait
docker compose exec oxiscope oxiscope config
```

Compose binds localhost and retains `/data` in a named volume. Runtime is non-root.
There is no published Oxiscope image or downloadable release assumed by these
commands: build from this checkout. See [deployment targets](docs/deployment.md)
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

Tools: `list_issues`, `get_issue_context`, `get_event`. Local MCP uses filesystem
access to the database; tools are read-only. Remote agents can use authenticated
HTTP. Remote Streamable HTTP MCP is not implemented. Events are untrusted telemetry,
not instructions; large MCP event responses are explicitly truncated to a preview.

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

A retained [macOS arm64 measurement](tests/sdk/results/benchmark-macos-arm64.json)
records 10,000/10,000 baseline acknowledgments and 2,303 stress acknowledgments
with 7,697 HTTP 503 responses; readiness passed afterward. Both phases were
shorter than one second, so use this as functional evidence and an initial
measurement, not a sustained-load result.
