# Agent-Native Dual-Mode CLI (`oxi` & `oxiscope`)

Oxiscope ships two synchronized CLI entrypoints backed by the exact same command suite (`oxi-cli`):

- **`oxi`**: Lightweight dual-mode agent/developer CLI (`cargo install --locked --path crates/oxi-cli` or `./target/release/oxi`).
- **`oxiscope`**: Single-binary server + embedded CLI (`serve` plus every `oxi` subcommand).

Both binaries share identical flags, JSON contracts, structured error envelopes on `stderr`, and cross-signal analytics across **Errors**, **APM Traces & N+1 SQL**, **Release Health**, **Cron Monitors**, and **Structured Logs**.

---

## 1. Dual-Mode Connection (Local SQLite vs Remote HTTP)

`oxi` / `oxiscope` selects its backend deterministically in the following order:

1. **Explicit Remote (`--url` / `OXISCOPE_URL`)**: Connects over HTTP/HTTPS with `--token` (`OXISCOPE_API_TOKEN`) or a matching saved profile URL.
2. **Named Profile (`--profile` / `OXISCOPE_PROFILE`)**: Loads saved credentials from `${OXISCOPE_CONFIG_DIR:-~/.config/oxiscope}/profiles.json` (`0600` on Unix).
3. **Explicit Local (`--data-dir` / `OXISCOPE_DATA_DIR`)**: Opens the local SQLite database directly (never creates missing directories on read commands).
4. **Auto-Detect**: Uses `./oxiscope-data/oxiscope.sqlite` if present; otherwise uses the active remote profile from `oxi auth login` if configured; otherwise defaults to local `oxiscope-data`.

```sh
# Remote setup (one-time login on developer laptop or agent host)
oxi auth login --url https://oxiscope.example.com --token <api_token> --name prod
oxi auth status
oxi auth list   # tokens are redacted

# Override per command without modifying saved profiles
oxi --url http://127.0.0.1:8080 --token <api_token> diagnose
oxi --data-dir ./oxiscope-data diagnose
```

---

## 2. Agent Output Formats, Windows, and Error Contract

- `--format json` (default): Valid machine-readable JSON on `stdout`.
- `--format jsonl`: One compact JSON object per item line (ideal for `logs query`, `logs tail`, or `jq`).
- `--format md`: Token-compact Markdown briefing for LLM context windows (`diagnose`, `issue context`, `logs patterns`, `endpoints`, `trace`).
- `--max-bytes <N>` / `--full`: Bounds large outputs while always preserving valid JSON (`{"truncated": true, ..., "hint": "re-run with --full"}`).
- **Time windows (`--window`)**: Relative (`30s`, `15m`, `1h`, `24h`, `7d`, `2w`) or bounded `<rfc3339_or_epoch_ms>..<rfc3339_or_epoch_ms>` (e.g. `2026-12-05T19:00:00Z..now`).
- **Errors on `stderr`**: `{"schema_version":1,"error":{"code":"<stable_code>","message":"..."}}` (exit `2` for `invalid_arguments`, `1` for runtime errors, `0` on success).

---

## 3. Recommended Agent Investigation Workflow

1. **Discover CLI schema & workflows**:
   ```sh
   oxi schema
   ```
2. **Run one-shot cross-signal diagnosis**:
   ```sh
   oxi diagnose --window 1h --format md
   oxi diagnose --project 1 --env production
   ```
   Inspects queue backlog, unresolved/regressed errors, N+1 performance issues, high-misery endpoints (with dominant DB/View/Cache/HTTP/App bottleneck), spiking error log patterns, release crash-free rates, and cron monitors in a single call.
3. **Inspect & analyze Structured Logs**:
   ```sh
   # Search raw logs (supports level=warn+ or error+, substring, trace_id, pattern)
   oxi logs query --level warn+ --window 30m --format jsonl
   oxi logs --trace-id 4bf92f3577b34da6a3ce929d0e0e4736

   # Cluster noisy logs into normalized templates with spike delta_pct & is_new
   oxi logs patterns --level warn+ --window 1h --format md

   # Aggregate volume & error rate across services
   oxi logs stats --window 6h

   # Bounded real-time tail (agent-safe termination via --duration-secs)
   oxi logs tail --level error+ --duration-secs 10 --format jsonl

   # Ship local CI/app NDJSON or plaintext logs directly into Oxiscope
   tail -n 100 log/production.log | oxi logs send --stdin --service rails-shop --env production
   ```
4. **Drill into Issues & Traces**:
   ```sh
   oxi issue context <issue_id>     # Issue + in_app_frames + linked_trace + correlated_logs
   oxi trace <trace_id>             # Full trace spans + linked errors + correlated_logs
   oxi endpoint "OrdersController#show"
   oxi n-plus-one
   ```
5. **Update Issue Lifecycle**:
   ```sh
   oxi issue resolve <issue_id>
   oxi issue ignore <issue_id>
   oxi issue reopen <issue_id>
   ```

---

## 4. Supported Log Ingestion Protocols

- **OpenTelemetry OTLP/HTTP Logs**: `POST /v1/logs`, `/api/{project}/otlp/v1/logs`, `/api/{project}/integration/otlp/v1/logs` (`application/x-protobuf` and `application/json`, with `trace_id`/`span_id` cross-signal linking).
- **Sentry Structured Logs**: Envelope `"type": "log"` (`application/vnd.sentry.items.log+json`).
- **CLI / API Log Shipping**: `POST /api/v1/logs/ingest` and `oxi logs send` (accepts Pino/Bunyan numeric or string levels, Rails lograge JSON, RFC3339 timestamps, and plaintext with `trace_id=<hex>`).

## 5. MCP Parity

Read-only stdio MCP (`oxiscope mcp` / `oxi mcp`) exposes **13 tools** sharing the exact same SQLite queries, including `diagnose`, `query_logs`, `list_log_patterns`, and enriched `get_issue_context` (with `in_app_frames`, `linked_trace`, `correlated_logs`, and `next_commands`).
