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

Requires Rust, Node.js 22.12+ and Python 3.10+. Python only orchestrates the test;
all telemetry comes from official SDKs using their default HTTP transports.

```sh
python3 scripts/sdk-harness.py --install
# Subsequent runs:
python3 scripts/sdk-harness.py
```

The harness runs TypeScript/Node, TypeScript/Chromium and Rust fixtures against an
isolated local server. It checks payload preservation, grouping, API auth, CLI,
MCP, then kills and restarts the server and checks persistence. It cleans up the
process and temporary data. JSON results: `target/sdk-harness.json`.
`--skip-browser` explicitly reports a skipped browser, never a pass.

See [SDK selection, compatibility and coverage](docs/sdk-compatibility.md).

```sh
cargo test --locked -p oxi-server -p oxi-ingest -p oxi-catalog -p oxi-mcp
cargo clippy --locked -p oxi-server -p oxi-ingest -p oxi-catalog -p oxi-mcp --all-targets -- -D warnings
```

The earlier broad observability plan and Arrow/Parquet RFCs remain as historical
research in [PLAN.md](PLAN.md) and `docs/rfcs/`. The current POC uses transactional
SQLite storage and does not implement those older roadmap promises.
