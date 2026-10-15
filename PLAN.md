# Oxiscope — MVP Plan

> Historical observability research. Superseded for the active Rust error-tracking
> POC by README.md, docs/deployment.md and docs/sdk-compatibility.md (2026-10-15).
> The Arrow/Parquet roadmap below is not implemented by the current server.

> A modern, Rust-based open-source observability platform: OTLP-native ingest,
> plain-Parquet storage on object storage, SQL + PromQL queries, and an
> agent-native surface (MCP/CLI/API) alongside the web GUI.
> Version numbers and pricing in this document were verified against primary
> sources in July 2026; verification dates are noted inline.

---

## 1. Product principles

1. **Single binary, zero-dependency self-hosting.** One process, embedded web UI,
   SQLite metadata, local-disk or object-storage backend. No coordination
   services, no external databases, no cluster to operate for the common case.
2. **Object-storage-first economics.** The only durable store is zstd-compressed
   Parquet on S3-compatible storage. Multi-year retention of billions of events
   costs tens to hundreds of dollars per month, not thousands — and the honest,
   all-in number (compute + query-path requests/egress) is the one we publish.
3. **Open format as a feature.** The bucket is plain, hive-partitioned,
   DuckDB/Athena/Spark-readable Parquet with a self-describing manifest. Your
   data outlives this project, by design. This is a CI-tested contract, not a
   slogan.
4. **Standards compatibility as the migration on-ramp.** OTLP in; SQL, PromQL,
   and the Prometheus HTTP API out (so existing Grafana dashboards work
   unchanged). Trying oxiscope should require abandoning nothing.
5. **Agent-native, not agent-bolted-on.** MCP server, CLI, and a
   schema-discoverable SQL API with query-cost limits are v0.1 surfaces, not
   plugins.
6. **Cloud usage/cost as a first-class signal.** Native importers for cloud
   usage/billing telemetry (CloudWatch metrics, CUR 2.0, CloudFront logs, GCP
   billing/log exports) with calendar-aware growth analytics (WoW/MoM/YoY) —
   questions that are awkward everywhere else and that we ask daily ourselves.
7. **Honest claims.** Durability bounds, benchmark numbers, and compatibility
   scores are published with their limits stated. Anything we defer (e.g.
   full-text indexing in v0.1) is deferred openly on the roadmap.

**The cost math** (verified 2026-07): 100M logs/day @1KB with ~10x zstd-Parquet
compression → ~10GB/day stored. Three-year retention ≈ 11TB: S3 Standard ≈
$252/mo, IA ≈ $137/mo, Glacier-IR ≈ $44/mo (archive tier only: $0.03/GB
retrieval + 90-day minimum). All-in with a compute node and query-path costs:
roughly **$150–400/mo**, versus thousands per month for the same volume with
much shorter retention on typical SaaS observability pricing.

---

## 2. Core architecture (the part we never rewrite)

**FDAP core**: Arrow (memory) + DataFusion (query engine) + Parquet zstd-3 (the
only durable format) + object_store (S3/GCS/Azure/local) — the stack multiple
production observability databases converged on by 2026.

### Write path

```
OTLP / importers
  → normalize (canonical Arrow schema + JSON variant overflow column)
  → WAL append (segmented WAL: 64MB preallocated segments, CRC framing, group fsync)
  → per-table Arrow memtable
  → flush (128–256MB or 5 min): zstd-3 Parquet sorted by (service.name, timestamp)
  → object_store upload → catalog (SQLite) commit
  → truncate WAL only after the upload is confirmed
```

- Compaction: **TWCS** (time-window compaction; late data rewrites only its own
  window) merging to 100–512MB; emits trace_id/span_id **bloom filters** +
  timestamp page indexes; hot attributes are promoted from the variant column to
  real columns.
- **Rollups (raw → hourly → daily) and span-derived RED metrics are computed at
  compaction**, not at ingest (avoids streaming windows and late-span problems).
- Tiering: S3 lifecycle rules (Standard → 30d IA → 90d Glacier-IR); the catalog
  is tier-aware; the planner warns on cold-tier reads and prefers rollups for
  long ranges.

### Object-storage backend portability (verified 2026-07-05)

oxiscope must be equally reliable on any S3-compatible backend — self-hosters
use many providers and self-hosted stores, and conditional-write (ETag CAS)
support varies widely across them (some support If-None-Match/If-Match fully;
some don't implement it; at least one popular self-hosted store cannot support
it by design). Consequences baked into the architecture:

- **Leases/coordination live in the catalog DB (SQLite/Postgres), never on
  storage-layer CAS.** A 3-request capability probe runs at startup (PUT
  If-None-Match:* → replay must 412); backends without support degrade
  gracefully instead of corrupting the catalog.
- **Provider flavor flags**: path-style addressing, multi-object-delete toggle,
  conditional-put mode, copy_if_not_exists header — all exposed by the
  object_store crate.
- **Latency spread is real** (tens of ms p90 GET on the fastest providers,
  ~100–200ms on others; some providers add per-bucket request-rate caps) → the
  NVMe read-through cache is load-bearing, and range-read fan-out is coalesced.
- Data-gravity guidance for docs: keep cloud-provider-origin data (billing
  exports, CDN logs) in the same cloud/region it is generated in; place
  self-generated telemetry wherever storage and egress economics are best.

### The five never-rewrite boundaries

1. **Versioned segment format** (Parquet file + catalog row: ULID, signal,
   min/max ts, tier, named artifact slots — reserved for full-text index splits,
   rollups, profiles)
2. **Catalog trait** (SQLite first; Postgres for cluster mode)
3. **object_store abstraction**
4. **Canonical Arrow schemas** (versioned; do not freeze in week 1)
5. **Every query surface (SQL/PromQL/GUI/CLI/MCP) compiles to DataFusion plans**
   — nothing bypasses the per-signal TableProvider to touch storage

Plus two seams added by design review:

6. **Tenant column + bucket path prefix from day one** (even while unused) —
   retrofitting tenancy into a shipped segment format is the classic forced
   rewrite
7. **A crash-consistency spec**: idempotent ULID segment naming, replay dedup,
   orphan segment GC. The `kill -9` harness must test **duplication and
   orphaning**, not just loss

### Schema (schema-on-write wide tables + variant overflow)

- `logs(timestamp, severity_num/text, service_name, trace_id, span_id, body, resource, attrs<variant>, schema_url)`
- `spans(trace_id, span_id, parent_id, name, kind, status, start, duration_ns, service_name, attrs, events)`
- metrics split per point type (gauge/sum/histogram/exp_histogram/**summary** —
  CloudWatch's OTLP output is Summary-typed; landing it correctly matters)
- `usage(timestamp, provider, service, resource_id, metric, value, unit, tags)` —
  the fourth first-class signal
- **Supported from day 1**: Prometheus native histograms (OTLP exponential
  histograms map to them), UTF-8/dotted metric names, **OTLP delta→cumulative
  temporality conversion** (otherwise rate() is silently wrong; must be decided
  before schema freeze)

Details: [RFC 0001](docs/rfcs/0001-canonical-schemas.md).

### Storage layout (identical local/S3)

```
oxiscope/data/{logs|spans|metrics|usage}/date=YYYY-MM-DD/hour=HH/<ulid>.parquet
oxiscope/index/...          # reserved for full-text index splits (v0.2)
oxiscope/rollups/{hourly,daily}/...
oxiscope/_catalog/          # SQLite snapshots + _manifest.jsonl → self-describing, disaster-recoverable bucket
wal/                        # local only
```

Details: [RFC 0002](docs/rfcs/0002-segment-format.md).

---

## 3. Standards-compatibility priorities

### Ingest (ordered by ecosystem reach ÷ implementation cost)

1. **OTLP v1.x** (spec v1.10.0; traces/metrics/logs Stable): gRPC :4317 (tonic)
   + HTTP protobuf/JSON :4318 (axum), `/v1/{traces,metrics,logs}`. This alone
   covers OTel SDKs, the Collector, modern tracing, Vector, and Fluent Bit.
2. **Prometheus remote_write 1.0** (snappy protobuf). RW 2.0 is still
   experimental/RC as of mid-2026; accept via Content-Type negotiation but don't
   rely on it.
3. **Loki push API** (protobuf+JSON) — post-MVP shim.
4. **Elasticsearch `_bulk` subset** (a small ES-compatible surface captures the
   Filebeat/Logstash/Fluent Bit/Vector shipper ecosystem) — post-MVP.
5. syslog RFC5424/3164 — post-MVP.
6. **Never**: native Jaeger-Thrift/Zipkin receivers (Jaeger v1 EOL'd 2025-12-31;
   Zipkin exporters deprecated upstream). Long-tail sources are documented as
   "put an OTel Collector in front."

### Query

1. **SQL (DataFusion) is the native language** — shared by humans, CLI, MCP,
   agents; responses as JSON / Arrow IPC / Parquet via Accept negotiation
   (agent- and bulk-analytics-friendly).
2. **PromQL + the Prometheus HTTP API gates the public launch**:
   `/api/v1/{query,query_range,labels,label/{name}/values,series,status/buildinfo}`
   — the surface Grafana needs to use oxiscope as a Prometheus datasource.
3. LogQL / TraceQL: later (minimal adoption outside their home stacks; the CNCF
   unified-QL effort is still a draft — don't bet on it).
4. **Growth-analytics UDFs are the product**: `time_bucket()`, `wow()`, `yoy()`,
   `period_over_period()` — precisely what PromQL struggles to express.

**The honest PromQL budget**: an AST parser is the easy part; lookback,
staleness markers, rate() boundary extrapolation, counter resets, vector
matching, and native-histogram functions are all execution-engine work, and
partial implementations plateau near ~70% compliance and draw criticism for it.
**Plan: a dedicated 4–6-week workstream building on an existing Apache-2.0
PromQL-on-DataFusion implementation, started early in parallel; publish a
compliance score only if it exceeds ~90%.**

---

## 4. Week-1 action list (dogfood first)

### Day 1 morning, before any code (irreversible; every day of delay is a day of lost data)

- [ ] Enable **AWS Data Exports CUR 2.0** (Parquet, resource IDs, daily → S3).
      Free, **no backfill** — billing-grade YoY ground truth starts accumulating
      only from enablement day
- [ ] Enable **CloudFront standard logging v2** (writes Parquet directly to S3
      with automatic partitioning)
- [ ] Enable **GCP Cloud Billing BigQuery detailed export** (also no backfill)

### Days 1–2: skeleton + OTLP vertical slice

Cargo workspace + the two load-bearing design docs: **canonical Arrow schemas
(versioned)** and the **segment/manifest format RFC (versioned, not frozen
yet)**. OTLP types via direct prost/tonic codegen from opentelemetry-proto (no
opentelemetry-rust SDK dependency). OTLP gRPC+HTTP receive → simple WAL →
memtable → local zstd Parquet.

### Days 3–4: query + real data flowing

- DataFusion over the Parquet directory, `POST /api/v1/sql` + `oxi query` CLI
- Point an already-OTel-instrumented service's OTLP exporter at it
- Stand up one **OTel Collector gateway**:
  - `awscloudwatchreceiver` polling **CloudFront's six free metrics in
    us-east-1** hourly (CloudFront is global; its metrics live only in us-east-1)
  - plus per-region **AWS/S3 BucketSizeBytes (per storage class) +
    NumberOfObjects** (published daily, free; sparse daily metrics need
    out-of-order tolerance)
  - everything exports OTLP to oxiscope. Zero AWS-side infrastructure; API cost
    is pennies per month
  - Notes: polling receivers must run as singletons, and CloudWatch's OTLP
    output is **Summary-typed** (min/max at quantiles 0/1) — land it correctly

### Days 5–7: answer the two dogfood questions

Save as `queries.md` (simultaneously the acceptance test, the design material
for the growth functions, and raw material for launch content):

1. Batch-job success rate and p95/max duration by day (trace-per-job convention:
   root span status + `job.*` attributes)
2. CloudFront daily GB served with WoW delta; S3 capacity growth by storage class

**Week-1 exit criterion: answering "how fast is CDN usage growing" and "did any
jobs fail overnight, and are they getting slower" happens in oxiscope, not the
cloud console** — with data flowing through the real ingest path (schemas, WAL,
and Parquet layout are the ones v1.0 will still read), not a throwaway prototype.

### The YoY trick

CloudWatch retains **455 days of hourly data (455 > 365)**: a one-shot
`oxi import cloudwatch-backfill` pulls 15 months of history on first run → the
YoY chart is demoable on launch day, without waiting a year for CUR to
accumulate.

---

## 5. Milestones (~14 weeks to public launch)

| Weeks | Milestone | Demonstrable outcome |
|---|---|---|
| 1–2 | Vertical slice + dogfood data flowing + the two format design docs | Real SQL answers the two dogfood questions |
| 2–4 | Durable core: segmented WAL, truncate-after-S3-confirm, SQLite catalog + S3 snapshots, NVMe read-through cache, TWCS, **crash harness covering loss/duplication/orphans**, **backpressure protocol** (OTLP partial success, gRPC RESOURCE_EXHAUSTED / HTTP 429, WAL disk watermarks, per-stream field/cardinality caps), **many-field pathological-stream stress test** (a documented failure mode of comparable systems) passing before schema freeze | `kill -9` loses nothing and duplicates nothing; DuckDB reads the bucket directly |
| 4–6 | **Usage signal**: CUR 2.0 importer (**restatement-aware: upsert by billing period + Manifest assembly ID**, never append-only — else growth numbers silently double-count), the CloudWatch 455-day backfill command, rollups (hourly/daily), `wow()/yoy()/time_bucket()` UDFs, **BigQuery→GCS Parquet scheduled bridge** (GCP billing lands only in BigQuery), **GCS log-sink JSON LogEntry import format** (the zero-Logging-fee export path: `_Default` exclusion + GCS sink; no OTLP export exists from Cloud Logging; Pub/Sub throughput pricing makes it tail-only; network-telemetry log generation fees apply regardless of routing and are reduced only by sampling — verified against official pricing 2026-07-06) | One SQL statement answers "daily GB served with WoW and YoY" |
| 6–9 | GUI alpha (parallel with PromQL): embedded SPA — copy-paste onboarding page, Logs explore (virtualized table + live tail + facets), trace waterfall, Jobs stability view (RED spanmetrics + failure streaks), Usage & Growth dashboard, Perses-compatible JSON persistence ‖ **PromQL workstream starts** | Clean-machine 5-minute quickstart runs end-to-end; **Grafana uses oxiscope as a Prometheus datasource (if the GUI slips, Grafana is the fallback UI)** |
| 9–11 | Agent surface + **alert engine**: MCP server (rmcp, stdio + Streamable HTTP, schema discovery, cost-limited SQL, `search_logs`/`get_trace`/`growth_report`); alerts need a firing/resolved state machine, Slack/email (not just webhooks), and **absence detection** ("no successful run of job X in N hours" — a hung or OOM-killed job never emits its root span, so trace-per-job is blind to the most important failure mode) | An agent triages a deliberately-broken job end-to-end over MCP (recorded as the launch demo); a forced job failure pages the on-call phone |
| 11–14 | Hardening + release engineering: TLS + tiered tokens (**MCP read-only by default with its own credential**, per-query memory/S3-cost budgets), upgrade-migration tests (catalog migrations, cross-version segment reads, safe downgrade), `oxiscope demo` seeder, **quickstart forces a volume mount** (or the first tester's WAL evaporates with the container), signed static musl builds, **reproducible benchmark repo (honest all-in numbers)**, docs site | Public launch with the benchmark number in the title; two dogfood posts |

**Full-text search is explicitly deferred to v0.2** (safe — the segment format
reserves an artifact slot) and stated publicly on the roadmap — "grep a billion
logs" is the one promise the MVP should openly postpone rather than quietly
fail. MVP log search = DataFusion scans + bloom/page pruning.

---

## 6. Tech stack (versions verified 2026-07)

| Layer | Choice | Notes |
|---|---|---|
| Query engine | DataFusion 54 | Production-proven across multiple observability databases; custom TableProvider per signal |
| Format | arrow-rs / parquet 59, zstd-3 | Near-monthly majors: **pin and upgrade in quarterly batches** |
| Object storage | object_store 0.14 | Unified async API for S3/GCS/Azure/local |
| gRPC / HTTP | tonic 0.14 (maintenance mode, sufficient) + axum 0.8.9 | Shared hyper 1.x; OTLP gRPC+HTTP on one stack |
| OTLP types | opentelemetry-proto codegen | Do **not** depend on the opentelemetry-rust SDK |
| Catalog | rusqlite 0.40 (→ Postgres for cluster) | Hand-roll the WAL (no production-grade general-purpose Rust WAL crate exists) |
| Full-text (v0.2) | tantivy 0.26 | Single-vendor maintenance risk → hide behind a `SearchIndex` trait |
| PromQL | promql-parser 0.4.2 (Apache-2.0) + a vendored Apache-2.0 execution engine | No Rust LogQL parser exists — write our own later |
| MCP | rmcp 2.1 (official SDK) | stdio + Streamable HTTP, same binary |
| CLI / TUI | clap 4.5 / ratatui 0.30 (TUI deferred) | |
| SPA embedding | rust-embed 8.11 (axum integration) + cargo-zigbuild musl | |
| Frontend | Vite 8 (Rolldown) + React + Tailwind + shadcn/ui | |
| Charts | **uPlot** (dense time series, canvas, 100k-point class) + Recharts v3 for KPI cards only (freezes >5k points) | Dashboard persistence via the **Perses JSON spec** (CNCF; pin the version, the spec still moves) |
| Log table | TanStack Virtual v3 | |

### Dev/CI object-storage environments (verified 2026-07-05)

- **Unit tests**: `object_store::memory::InMemory` (in-process). **Daily dev**:
  `LocalFileSystem` (= the product's local-disk mode, same TableProvider code) —
  most development needs no emulator at all.
- **In-process S3 integration tests**: `s3s-fs` (0.14.x, active; source-verified
  If-Match/If-None-Match → 412) — starts inside `cargo test`, zero Docker.
- **CI three-backend matrix** ("works on any S3-compatible store" is a verified
  contract): a pinned high-fidelity AWS emulator (LocalStack 4.14.0 — the same
  choice as upstream object_store CI; pin it, the community edition ended
  2026-03), a lightweight real store with conditional-write support
  (SeaweedFS ≥4.08), and a deliberately CAS-free store (Garage v2.3) to prove
  the capability probe degrades gracefully.
- **In-process alternative**: moto server (v5.2.x, complete conditional writes)
  as an AWS-semantics second opinion. Emulators whose conditional-PUT is a
  non-atomic emulation are excluded (false negatives on CAS-race tests).
- **Fault-injection layer (the crash-harness strategy)**: emulators only prove a
  "correct S3"; crash consistency needs a "lying S3" — a
  `FaultInjectingObjectStore` wrapper + `fail-parallel` failpoints injecting
  S3-semantic faults deterministically at the ObjectStore boundary (503
  SlowDown, **PUT-succeeded-but-response-lost** = the classic duplication
  trigger, partial multipart failures), plus object_store's built-in
  `ThrottleStore`; an s3s fault middleware adds network realism. Whole-system
  deterministic simulation testing is a future option.

---

## 7. License & business model

**Decided (2026-07-04): Apache-2.0 + a public no-relicense covenant + a
commitment that SSO/SAML stays in OSS forever.**

- The 2023–2025 wave of open-source relicensing events showed that restrictive
  relicensing reliably destroys community trust; a permissive license with a
  public commitment is the trust differentiator this project runs on.
- Understand the price: Apache-2.0 gives zero cloud-vendor protection, and **the
  decision is irreversible** (a later relicense = community destruction).
  Monetize via open core + hosted cloud with a genuinely generous free tier,
  launching cloud 12–18 months after OSS traction.
- **Never claim "DCO-only/no-CLA makes a rug-pull legally impossible" — that is
  wrong as a matter of copyright law** (permissively-licensed contributions can
  be incorporated into future differently-licensed versions). The honest
  version: "you can always fork the last Apache release, and your data is plain
  Parquet."

## 8. Risk register

1. **Timeline realism**: five surfaces (ingest/storage/query/GUI/MCP) + a public
   launch in 12–15 weeks is optimistic by 2–3x. AI-assisted development
   multiplies code volume, not review bandwidth on durability-critical code.
   Anchors: **dogfood-usable in weeks 1–2, public v0.1 around month 3.5**, with
   a private design-partner phase continuously polishing the GUI (the least
   automatable differentiation axis).
2. **Data correctness > everything**: CUR restatement double-counting, OTLP
   at-least-once replay, delta/cumulative confusion — any one silently corrupts
   the growth numbers the launch content is built on. The usage signal's
   correctness semantics (UTC vs local "daily," costs labeled as estimates) are
   the product.
3. **Durability claims must be honest**: "kill -9 zero loss" holds only for
   process crashes; instance/disk loss drops everything after the last confirmed
   S3 upload (≤ one flush interval). Say so, or offer optional WAL mirroring.
4. **Single-process resource isolation**: one SQL statement scanning a year of
   data must not OOM ingest — memory pools, spill, admission control, query kill.
5. **Define S3-outage behavior**: WAL grows unbounded → disk fills → then what?
   Watermarks + 429 backpressure.
6. **The competitive window decays quarter by quarter** — shipping beats
   completeness.
7. **The launch is one bullet**: benchmark numbers will be adversarially
   reproduced (a wrong number is fatal); one bad quickstart experience defines
   the project's reputation; self-hosted tools get audited hard once popular.
   Signed releases, no default-open write ports, and a vulnerability-disclosure
   process from day one.
8. Watchlist: single-vendor maintenance risk on key dependencies, the arrow-rs
   version treadmill, the unstable Perses spec, OTel-Arrow/OTAP Phase 2 (the
   ingest abstraction should be able to accept OTAP later).

## 9. Launch playbook

- The winning v0.1 formula: **one signal nailed + one quantified claim + a
  one-line install**
- Launch title carries the honest all-in number (e.g., "a single Rust binary;
  three years of a billion logs for ~$X/mo; readable by DuckDB")
- Two dogfood posts: "I finally know what my CDN/storage costs daily and how
  fast they grow" + "monitoring batch-job stability with OTLP traces"
- Comparison/pricing-explainer content is the proven organic-growth engine in
  this category
- Agent-native demo: a recorded clip of a coding agent triaging a failed job
  over MCP
