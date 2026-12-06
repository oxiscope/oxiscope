# Oxiscope MCP Guide (`modelcontextprotocol/rust-sdk` / `rmcp`)

Oxiscope implements the official Model Context Protocol using [`modelcontextprotocol/rust-sdk`](https://github.com/modelcontextprotocol/rust-sdk) (`rmcp 3.12`), giving AI coding agents (Claude Code, Cursor, VS Code Copilot, Antigravity, etc.) direct structured access to errors, APM bottlenecks, SQL call stacks, StackProf flamegraph hotspots, logs, releases, and cron monitors.

---

## 1. Dual Transports

| Mode | Command / Endpoint | Auth | Read-Only Default |
| :--- | :--- | :--- | :--- |
| **Streamable HTTP** (recommended for hosted/shared servers) | `http(s)://<host>:<port>/mcp` | `Authorization: Bearer <API_TOKEN>` (returns `401` + `WWW-Authenticate: Bearer` if missing) | `false` — pass `--mcp-allow-writes` (or `OXISCOPE_MCP_ALLOW_WRITES=true`) to enable write tools |
| **Stdio Remote** (`oxi` proxy to remote Oxiscope HTTP) | `oxi --url <URL> --token <API_TOKEN> mcp` (or `--profile <name>`) | Uses Bearer token / mTLS CA from CLI flags or `oxi auth login` | `false` — pass `--allow-writes` (or `OXISCOPE_MCP_ALLOW_WRITES=true`) to enable write tools |
| **Stdio Local** (direct read-only SQLite) | `oxi --data-dir <PATH> mcp` (or `oxiscope --data-dir <PATH> mcp`) | Local filesystem access | `false` — pass `--allow-writes` to enable `update_issue_status` |

---

## 2. Client Configuration Examples

First fetch your token and base URL via `oxiscope --data-dir <DATA_DIR> config`.

### Claude Code (Streamable HTTP)

```sh
claude mcp add --transport http oxiscope http://127.0.0.1:8080/mcp \
  --header "Authorization: Bearer <API_TOKEN>"
```

### Cursor / VS Code / Antigravity `mcp.json` (Streamable HTTP)

```json
{
  "mcpServers": {
    "oxiscope": {
      "type": "http",
      "url": "http://127.0.0.1:8080/mcp",
      "headers": {
        "Authorization": "Bearer <API_TOKEN>"
      }
    }
  }
}
```

### Stdio via `oxi mcp` (Remote Profile or Local SQLite)

```json
{
  "mcpServers": {
    "oxiscope-remote": {
      "command": "oxi",
      "args": ["--url", "http://127.0.0.1:8080", "mcp"],
      "env": {
        "OXISCOPE_API_TOKEN": "<API_TOKEN>"
      }
    },
    "oxiscope-local": {
      "command": "oxi",
      "args": ["--data-dir", "/path/to/oxiscope-data", "mcp"]
    }
  }
}
```

---

## 3. Exposed MCP Capabilities

### Tools (18 Read-Only + 1 Opt-In Write)

| Tool | Read-Only | Purpose |
| :--- | :--- | :--- |
| `get_ingestion_status` | Yes | Durable SQLite queue counts, pending bytes, oldest receipt time, and indexed event count |
| `list_projects` | Yes | Monitored projects (`id`, `slug`, `name`, `created_at`) with `ingest_key` redacted |
| `diagnose` | Yes | One-shot cross-signal synthesis (errors, N+1 SQL, high allocations, endpoint latency, trends & anomalies, log spikes, deploys, releases, cron monitors) |
| `list_issues` | Yes | Filter unified error & performance issues (`project_id`, `status`, `category`, `limit`, `offset`) |
| `get_issue_context` | Yes | Issue details, correlated logs, and latest representative event (bounded to 24 KiB) |
| `get_event` | Yes | Full error event payload by `event_id` (bounded to 24 KiB) |
| `list_endpoints` | Yes | Endpoints ranked by Impact / User Misery / Allocations score (`op_class`, `sort`, `window_minutes`, `p50`/`p95`/`p99`, `avg_allocations`, `high_allocations`, `segments`, breakdown) |
| `get_endpoint_detail` | Yes | Histogram buckets, per-segment latency (`segment`), Skylight-style `aggregate_trace` (`latency_range`: `full`/`fastest`/`slowest`, `node_id` expansion, `[alloc! ~N]`, `until_ms`), SQL queries with multi-frame `call_stack` & N+1 markers, method hotspots, and exemplar traces |
| `get_trace_node_detail` | Yes | Inspect a single `[#node_id]` from `aggregate_trace`: full normalized SQL/span description, occurrence %, average/max reps, `avg_allocations`, and multi-frame in-app `call_stack` |
| `list_n_plus_one` | Yes | Top repeated N+1 SQL offenders with call stacks |
| `get_trace` | Yes | Sampled trace with Skylight collapsed `event_sequence`, allocations, linked errors, correlated logs, and profile summary |
| `get_trace_profile` | Yes | Focused StackProf / CPU hotspots (`top_functions`, `in_app_only`, `limit`) |
| `query_logs` | Yes | Search structured logs by `service`, `level` (`warn+`, `error+`), `trace_id`, `pattern`, or substring |
| `list_log_patterns` | Yes | Clustered log templates with `delta_pct` spike detection and `is_new` flag |
| `list_releases` | Yes | Release Health session totals and `crash_free_rate` |
| `list_deploys` | Yes | Deployment timeline (auto-tracked releases & explicit CI markers) with git SHA, request counts, error rates, and session crash-free rates |
| `get_latency_trends` | Yes | Bucketed latency/throughput/allocation trends aligned with deploys, baseline & pre/post-deploy comparison, endpoint movers, and structured anomalies |
| `list_monitors` | Yes | Cron Monitor schedules, check-in status, and OK/Error counters |
| `update_issue_status` | Opt-in write (`--allow-writes` / `--mcp-allow-writes`) | Set issue status to `resolved`, `unresolved`, or `ignored` |

### Resources & Resource Templates (`application/json`)

- `oxiscope://status` — Live ingestion queue and indexing status
- `oxiscope://projects` — Monitored projects list (secrets redacted)
- `oxiscope://projects/{project_id}/diagnose` — Cross-signal project diagnosis snapshot (last 60m)
- `oxiscope://issues/{issue_id}` — Issue context with correlated logs and bounded event payload
- `oxiscope://traces/{trace_id}` — Compacted trace detail with `event_sequence` and profile hotspots

### Prompts

- `triage-project` (`project_id`, `environment`)
- `investigate-slow-endpoint` (`transaction`, `project_id`)
- `investigate-trace` (`trace_id`)
