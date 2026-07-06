# RFC 0002: Segment & manifest format, catalog, crash consistency (v0 — DRAFT)

- Status: **DRAFT v0** — versioned, not frozen. Same freeze gate as RFC 0002.
- Date: 2026-07-04
- Owner crates: `oxi-store`, `oxi-catalog`, `oxi-wal`

## 1. The segment

The **segment** is the immutable, versioned unit of storage:

> one Parquet file + one catalog row + zero or more named **artifact slots**.

- Parquet: zstd level 3, sorted `(service_name, timestamp)`, row groups ~1M rows,
  target file size 100–512 MB post-compaction (128 MB / 5 min flush trigger),
  page index on `timestamp`, bloom filters on `trace_id`/`span_id`
  (compaction-time), key-value metadata: `oxiscope.format_version`,
  `oxiscope.schema_version`, `oxiscope.signal`.
- Artifact slots (names reserved now, populated later): `fulltext` (tantivy
  split, v0.2 — with a self-describing hotcache footer), `rollup` (lineage pointer),
  `profiles` (future 5th signal).
- **DuckDB-readability is CI-enforced**: a check queries the bucket with DuckDB
  on every release. No Parquet features that break it (no VARIANT logical type
  for now).

## 2. Bucket layout (identical local/S3)

```
oxiscope/
  data/<tenant>/<signal>/date=YYYY-MM-DD/hour=HH/<ulid>.parquet
  index/<tenant>/<signal>/date=.../<ulid>.fulltext        # v0.2, reserved
  rollups/<tenant>/<signal>/{hourly,daily}/date=.../<ulid>.parquet
  _catalog/
    snapshot-<ts>.sqlite        # hourly catalog snapshots
    _manifest.jsonl             # append-only journal → bucket is self-describing
```

`<tenant>` is `"default"` in v0.1 but present in every path (RFC 0001 §3).
Hive-style `date=`/`hour=` partitioning keeps external engines (DuckDB, Athena,
Spark) partition-aware with zero oxiscope involvement.

Tiering is S3 lifecycle rules only (Standard → IA 30d → Glacier-IR 90d). The
catalog is tier-aware; the planner warns on cold reads and prefers rollups for
long ranges. **Local-disk mode needs its own retention enforcement code path**
(no lifecycle rules exist there); TTL deletion goes through the catalog
(tombstone → delete object → drop row) so queries never see dangling files.

**One bucket is the deployment unit.** S3 throughput scales per *prefix*
(~3,500 PUT/s / 5,500 GET/s each, auto-scaling), and the layout above spreads
load across date/signal prefixes naturally; IAM and lifecycle rules also
scope by prefix (ingest writes `data/`, query is read-only, only the
compactor deletes; `rollups/` never tiers down). Multiple buckets only for:
providers with per-bucket rate limits, cross-region
residency, or BYO-bucket enterprise tenants.

Day-1 bucket settings: versioning **off** (immutable ULID segments +
compaction churn would double-bill; deletion safety comes from tombstone
grace + reconciliation), lifecycle rules incl. **abort incomplete multipart
uploads at 7 days** (orphan-cost control), block public access, SSE-S3,
no Object Lock, three prefix-scoped IAM roles (writer/reader/compactor).

## 3. Catalog (SQLite v0.1; `Catalog` trait → Postgres for cluster mode)

```sql
CREATE TABLE segments (
  ulid            TEXT PRIMARY KEY,          -- also the object key stem
  tenant          TEXT NOT NULL DEFAULT 'default',
  signal          TEXT NOT NULL,             -- logs|spans|metrics_*|usage
  time_min_ns     INTEGER NOT NULL,
  time_max_ns     INTEGER NOT NULL,
  tier            TEXT NOT NULL DEFAULT 'standard',
  size_bytes      INTEGER NOT NULL,
  row_count       INTEGER NOT NULL,
  format_version  INTEGER NOT NULL,
  schema_version  INTEGER NOT NULL,
  promoted_cols   TEXT,                      -- JSON array
  artifacts       TEXT,                      -- JSON {slot: object_key}
  services        TEXT,                      -- JSON array, pruning aid
  state           TEXT NOT NULL DEFAULT 'live',  -- live|compacting|tombstoned
  created_at      INTEGER NOT NULL
);
CREATE INDEX idx_segments_prune ON segments(tenant, signal, time_min_ns, time_max_ns);
-- plus: schemas, dashboards, alert_rules, sources, api_tokens, leases, meta(kv)
```

Catalog is the query planner's pruning source (time × signal × service × tier).
At founder scale it holds 10⁴–10⁵ rows for 10¹¹ log rows — it never stores data.

Leases: compaction and cloud pollers take a single-writer lease row
(`leases(name, holder, expires_at)`) — one compactor at a time, pollers are
singletons.

## 4. Write path & crash consistency (the fatal-bug surface)

```
WAL append (fsync group ~10ms)
  → memtable
  → flush: write Parquet locally (also serves as write-through cache)
  → PUT to object store            (A)
  → catalog INSERT                 (B)
  → _manifest.jsonl append         (C, async)
  → WAL truncate                   (D, only after B commits)
```

Ordering A → B → D is mandatory. The harness must prove all three failure
classes, not just loss:

- **Loss** (kill -9 anywhere): WAL replays everything not yet truncated. Bound
  stated honestly: zero loss on process crash; on instance/disk loss, up to one
  flush interval is gone (WAL is local). Optional WAL→S3 mirroring later.
- **Duplication** (crash between B and D → replay re-flushes): segment identity
  is **deterministic** — ULID derived from
  `(wal_segment_id, first_record_offset)`, so a re-flush produces the *same*
  object key (idempotent PUT) and `INSERT OR IGNORE` on the same primary key.
  At-least-once replay must not inflate the founder's growth numbers.
- **Orphans** (crash between A and B → object exists, catalog doesn't know):
  startup + daily **reconciliation pass** lists the bucket against the catalog;
  orphaned objects older than a grace window are adopted (if manifest-decodable)
  or quarantined. Abandoned multipart uploads: bucket policy + explicit abort.

Catalog loss: rebuildable from `_manifest.jsonl` + object listing (the bucket is
self-describing). Snapshot cadence bounds config loss (dashboards/alerts) —
stated RPO: 1h; backup/restore runbook ships with v0.1 docs.

## 5. Backpressure & ingest governance (acceptance criteria, not features)

- OTLP: `ExportPartialSuccess` on partial rejects; gRPC `RESOURCE_EXHAUSTED` /
  HTTP 429 with `Retry-After` when shedding (SDK/Collector retry semantics
  depend on these).
- WAL disk watermarks: warn at 70%, shed non-critical signals at 85%, hard-stop
  ingest (429 everything) at 95% — defined behavior when S3 is down for hours.
- Per-stream caps (defaults, configurable): ≤ 4,096 distinct attr keys per
  stream (beyond → overflow column only, warn), ≤ 1M active metric series
  (beyond → reject with a named error). The many-field (80k+) pathological stream test
  (a documented failure mode of comparable systems) runs against these caps before schema freeze.
- Query side: per-query memory budget (DataFusion memory pool + spill), S3
  cold-read cost guard, kill switch. MCP tools get read-only tokens and tighter
  default budgets.

## 6. Schema evolution & upgrades

- `format_version` (segment layout) and `schema_version` (RFC 0001) are
  independent integers; both live in catalog rows and Parquet metadata.
- Readers must read all versions ≤ theirs; CI keeps golden segments from every
  released version and runs cross-version read tests + a downgrade test
  (n → n−1 must fail *safely*, with a clear error, never corrupt).
- Heterogeneous reads after hot-attribute promotion: old segments hold `attrs.foo`
  in the overflow JSON, new ones as a real column. The TableProvider unifies
  them: `WHERE attrs.foo = 'x'` plans as
  `coalesce(promoted_col, json_extract(attrs, '$.foo'))` per segment, resolved
  by the catalog's `promoted_cols`. Type conflicts resolve to Utf8 + warn.
- SQLite catalog migrations are forward-only, numbered, applied on startup with
  a pre-migration snapshot.

## 7. Never-rewrite boundaries (restated from PLAN.md §2)

1. versioned segment format (this RFC) · 2. `Catalog` trait · 3. `object_store`
abstraction · 4. canonical Arrow schemas (RFC 0001) · 5. all query surfaces
compile to DataFusion plans — nothing below the per-signal TableProvider.
Plus reserved seams: tenant dimension everywhere; scale-out via catalog +
object store only (no node-to-node RPC), `--role ingest|query|compact|all`.
