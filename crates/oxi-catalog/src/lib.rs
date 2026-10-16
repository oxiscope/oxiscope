//! SQLite POC store. One project, durable atomic batches and idempotent event IDs.
use anyhow::{Context, Result, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    fs::OpenOptions,
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use uuid::Uuid;

/// Default and maximum logical payload budget for one indexing transaction.
pub const MAX_INDEX_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Count compact JSON's UTF-8 bytes without allocating a serialized payload.
/// Uses the same serializer as `Value::to_string`, including escaping and numbers.
pub fn serialized_size(value: &Value) -> serde_json::Result<usize> {
    let mut writer = ByteCounter(0);
    serde_json::to_writer(&mut writer, value)?;
    Ok(writer.0)
}

struct ByteCounter(usize);

impl Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("serialized JSON size overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Store {
    conn: Connection,
    directory: PathBuf,
    diagnostics_enabled: bool,
    last_write: Option<WriteDiagnostics>,
}

/// Successful write timing; commit includes SQLite's automatic checkpoint work.
/// Durations are wall time, not CPU or isolated fsync time.
#[derive(Clone, Debug, Serialize)]
pub struct WriteDiagnostics {
    pub operation: &'static str,
    pub normalization: Duration,
    pub precommit: Duration,
    pub commit: Duration,
}

#[derive(Debug, Serialize)]
pub struct CheckpointDiagnostics {
    pub busy: i64,
    pub log_pages: i64,
    pub checkpointed_pages: i64,
    pub elapsed: Duration,
}

#[derive(Clone, Serialize)]
pub struct Credentials {
    pub ingest_key: String,
    pub api_token: String,
}

#[derive(Serialize, Debug)]
pub struct IngestResult {
    pub accepted: usize,
    pub duplicates: usize,
    pub event_ids: Vec<String>,
}

#[derive(Debug)]
pub struct QueueFull;

impl Store {
    pub fn open(dir: &Path) -> Result<Self> {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(dir).context("create data directory")?;
        let path = dir.join("oxiscope.sqlite");
        let mut opts = OpenOptions::new();
        opts.create(true).write(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        opts.open(&path)?;
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA cache_size=-4096;")?;
        let version: u32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version > 2 {
            bail!("database schema is newer than this binary");
        }
        let tx = conn.transaction()?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS issues (
                id TEXT PRIMARY KEY, title TEXT NOT NULL, count INTEGER NOT NULL,
                first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL, latest_event_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY, issue_id TEXT NOT NULL REFERENCES issues(id),
                received_at INTEGER NOT NULL, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS issues_recent ON issues(last_seen DESC, id DESC);
            CREATE INDEX IF NOT EXISTS events_issue ON events(issue_id, received_at DESC);
            CREATE TABLE IF NOT EXISTS inbox (id TEXT PRIMARY KEY, received_at INTEGER NOT NULL, payload TEXT NOT NULL, bytes INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS inbox_size (singleton INTEGER PRIMARY KEY CHECK(singleton=1), events INTEGER NOT NULL, bytes INTEGER NOT NULL);
            INSERT OR IGNORE INTO inbox_size VALUES (1, 0, 0);
            CREATE TRIGGER IF NOT EXISTS inbox_insert AFTER INSERT ON inbox BEGIN UPDATE inbox_size SET events=events+1,bytes=bytes+NEW.bytes WHERE singleton=1; END;
            CREATE TRIGGER IF NOT EXISTS inbox_delete AFTER DELETE ON inbox BEGIN UPDATE inbox_size SET events=events-1,bytes=bytes-OLD.bytes WHERE singleton=1; END;
            PRAGMA user_version=2;")?;
        for key in ["ingest_key", "api_token"] {
            let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
            tx.execute(
                "INSERT OR IGNORE INTO settings VALUES (?1, ?2)",
                params![key, token],
            )?;
        }
        tx.commit()?;
        Ok(Self {
            conn,
            directory: dir.to_path_buf(),
            diagnostics_enabled: false,
            last_write: None,
        })
    }

    /// Opt in to one overwritten timing sample per enqueue/drain call.
    /// No diagnostic clock reads occur on the default production write path.
    pub fn enable_write_diagnostics(&mut self) {
        self.diagnostics_enabled = true;
    }

    /// Failed writes clear the previous sample rather than reporting stale timings.
    pub fn last_write_diagnostics(&self) -> Option<&WriteDiagnostics> {
        self.last_write.as_ref()
    }

    pub fn wal_autocheckpoint(&self) -> Result<u32> {
        Ok(self
            .conn
            .query_row("PRAGMA wal_autocheckpoint", [], |r| r.get(0))?)
    }

    pub fn synchronous_level(&self) -> Result<u32> {
        Ok(self
            .conn
            .query_row("PRAGMA synchronous", [], |r| r.get(0))?)
    }

    /// Profiling control only: zero transfers checkpoint responsibility to the caller.
    /// Does not change synchronous=FULL. Server code leaves SQLite's default intact.
    pub fn set_wal_autocheckpoint(&mut self, pages: u32) -> Result<()> {
        if pages > i32::MAX as u32 {
            bail!("WAL checkpoint page count exceeds SQLite's signed range");
        }
        self.conn.pragma_update(None, "wal_autocheckpoint", pages)?;
        Ok(())
    }

    /// Runs real checkpoint work; this is not a read-only statistics query.
    /// PASSIVE can return busy=0 while readers prevent checkpointing all log pages.
    /// Compare checkpointed_pages with log_pages to determine completion.
    pub fn checkpoint_passive(&self) -> Result<CheckpointDiagnostics> {
        let start = Instant::now();
        let (busy, log_pages, checkpointed_pages) =
            self.conn
                .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
        Ok(CheckpointDiagnostics {
            busy,
            log_pages,
            checkpointed_pages,
            elapsed: start.elapsed(),
        })
    }

    pub fn credentials(&self) -> Result<Credentials> {
        let read = |key| {
            self.conn
                .query_row("SELECT value FROM settings WHERE key=?1", [key], |r| {
                    r.get(0)
                })
        };
        Ok(Credentials {
            ingest_key: read("ingest_key")?,
            api_token: read("api_token")?,
        })
    }

    pub fn ready(&self) -> Result<()> {
        self.conn
            .query_row("SELECT 1 FROM settings LIMIT 1", [], |_| Ok(()))?;
        Ok(())
    }

    pub fn ingest(&mut self, events: Vec<Value>) -> Result<IngestResult> {
        let events = normalize(events)?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        let tx = self.conn.transaction()?;
        let mut result = IngestResult {
            accepted: 0,
            duplicates: 0,
            event_ids: vec![],
        };
        for (id, event) in events {
            result.event_ids.push(id.clone());
            if tx
                .query_row(
                    "SELECT 1 FROM events WHERE id=?1 UNION ALL SELECT 1 FROM inbox WHERE id=?1",
                    [&id],
                    |_| Ok(()),
                )
                .optional()?
                .is_some()
            {
                result.duplicates += 1;
                continue;
            }
            let title = title(&event);
            let issue = fingerprint(&event);
            tx.execute("INSERT INTO issues VALUES (?1, ?2, 1, ?3, ?3, ?4)
                ON CONFLICT(id) DO UPDATE SET count=count+1, last_seen=excluded.last_seen, latest_event_id=excluded.latest_event_id",
                params![issue, title, now, id])?;
            tx.execute(
                "INSERT INTO events VALUES (?1, ?2, ?3, ?4)",
                params![id, issue, now, event.to_string()],
            )?;
            result.accepted += 1;
        }
        tx.commit()?;
        Ok(result)
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Commit normalized envelopes to the durable inbox before acknowledging receipt.
    /// Each batch is indivisible; capacity rejection does not affect other batches.
    /// The bound counts serialized JSON bytes, not SQLite/WAL disk allocation.
    pub fn enqueue_batches(
        &mut self,
        batches: Vec<Vec<Value>>,
        max_pending_bytes: u64,
    ) -> Result<Vec<std::result::Result<IngestResult, QueueFull>>> {
        self.last_write = None;
        let start = self.diagnostics_enabled.then(Instant::now);
        let batches = batches
            .into_iter()
            .map(normalize)
            .collect::<Result<Vec<_>>>()?;
        let normalized = start.map(|_| Instant::now());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut pending: u64 = tx
            .prepare_cached("SELECT bytes FROM inbox_size WHERE singleton=1")?
            .query_row([], |r| r.get::<_, i64>(0))?
            .try_into()
            .context("negative inbox size")?;
        let mut results = Vec::with_capacity(batches.len());
        // Fixed statements are reused within and across transactions. Drop their
        // borrows before commit; rusqlite clears bindings when caching them.
        let mut exists = tx.prepare_cached(
            "SELECT 1 FROM events WHERE id=?1 UNION ALL SELECT 1 FROM inbox WHERE id=?1",
        )?;
        let mut insert = tx.prepare_cached("INSERT INTO inbox VALUES (?1,?2,?3,?4)")?;
        for batch in batches {
            let mut result = IngestResult {
                accepted: 0,
                duplicates: 0,
                event_ids: vec![],
            };
            let mut fresh = Vec::new();
            let mut seen = std::collections::HashSet::new();
            let mut bytes = 0u64;
            for (id, event) in batch {
                result.event_ids.push(id.clone());
                if !seen.insert(id.clone())
                    || exists.query_row([&id], |_| Ok(())).optional()?.is_some()
                {
                    result.duplicates += 1;
                } else {
                    let payload = event.to_string();
                    bytes = bytes
                        .checked_add(payload.len() as u64)
                        .context("inbox size overflow")?;
                    fresh.push((id, payload));
                }
            }
            if bytes > 0 && pending.saturating_add(bytes) > max_pending_bytes {
                results.push(Err(QueueFull));
                continue;
            }
            for (id, payload) in fresh {
                insert.execute(params![id, now, payload, payload.len() as i64])?;
                result.accepted += 1;
            }
            pending += bytes;
            results.push(Ok(result));
        }
        drop((exists, insert));
        let commit_started = start.map(|_| Instant::now());
        tx.commit()?;
        if let (Some(start), Some(normalized), Some(commit_started)) =
            (start, normalized, commit_started)
        {
            self.last_write = Some(WriteDiagnostics {
                operation: "enqueue",
                normalization: normalized.duration_since(start),
                precommit: commit_started.duration_since(normalized),
                commit: commit_started.elapsed(),
            });
        }
        Ok(results)
    }

    /// Index oldest receipts and remove them from the inbox in the same transaction.
    /// An indexing failure rolls back all effects, leaving receipts available for replay.
    /// Payload buffering is capped at 4 MiB per batch, except that a single larger
    /// receipt is always allowed so catalog callers cannot create a stuck queue.
    pub fn drain_pending(&mut self, limit: usize) -> Result<usize> {
        self.drain_pending_with_byte_limit(limit, MAX_INDEX_BATCH_BYTES)
    }

    /// Index up to `limit` receipts within a logical serialized-payload budget.
    /// The byte budget must be 1..=4 MiB. A first receipt larger than the budget
    /// is processed alone to guarantee forward progress. This is not an RSS bound.
    pub fn drain_pending_with_byte_limit(
        &mut self,
        limit: usize,
        max_payload_bytes: usize,
    ) -> Result<usize> {
        self.last_write = None;
        anyhow::ensure!(
            (1..=MAX_INDEX_BATCH_BYTES).contains(&max_payload_bytes),
            "index batch bytes must be between 1 and {MAX_INDEX_BATCH_BYTES}"
        );
        let start = self.diagnostics_enabled.then(Instant::now);
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let receipts = {
            let mut stmt = tx.prepare_cached(
                "SELECT id,received_at,payload,bytes FROM inbox ORDER BY rowid LIMIT ?1",
            )?;
            let mut rows = stmt.query([i64::try_from(limit).unwrap_or(i64::MAX)])?;
            let mut receipts = Vec::new();
            let mut buffered_bytes = 0usize;
            while let Some(row) = rows.next()? {
                let bytes =
                    usize::try_from(row.get::<_, i64>(3)?).context("invalid receipt byte count")?;
                if !receipts.is_empty() && buffered_bytes.saturating_add(bytes) > max_payload_bytes
                {
                    break;
                }
                receipts.push((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ));
                buffered_bytes = buffered_bytes.saturating_add(bytes);
            }
            receipts
        };
        let mut exists = tx.prepare_cached("SELECT 1 FROM events WHERE id=?1")?;
        let mut upsert_issue = tx.prepare_cached("INSERT INTO issues VALUES (?1, ?2, 1, ?3, ?3, ?4)
                    ON CONFLICT(id) DO UPDATE SET count=count+1,
                    first_seen=MIN(first_seen,excluded.first_seen),
                    last_seen=MAX(last_seen,excluded.last_seen),
                    latest_event_id=CASE WHEN excluded.last_seen>=last_seen THEN excluded.latest_event_id ELSE latest_event_id END")?;
        let mut insert = tx.prepare_cached("INSERT INTO events VALUES (?1,?2,?3,?4)")?;
        let mut delete = tx.prepare_cached("DELETE FROM inbox WHERE id=?1")?;
        for (id, received_at, payload) in &receipts {
            let event: Value = serde_json::from_str(payload)?;
            if exists.query_row([id], |_| Ok(())).optional()?.is_none() {
                let issue = fingerprint(&event);
                upsert_issue.execute(params![issue, title(&event), received_at, id])?;
                insert.execute(params![id, issue, received_at, payload])?;
            }
            delete.execute([id])?;
        }
        drop((exists, upsert_issue, insert, delete));
        let commit_started = start.map(|_| Instant::now());
        tx.commit()?;
        if let (Some(start), Some(commit_started)) = (start, commit_started) {
            self.last_write = Some(WriteDiagnostics {
                operation: "drain",
                normalization: Duration::ZERO,
                precommit: commit_started.duration_since(start),
                commit: commit_started.elapsed(),
            });
        }
        Ok(receipts.len())
    }

    pub fn queue_stats(&self) -> Result<Value> {
        self.conn.query_row("SELECT events,bytes,(SELECT received_at FROM inbox ORDER BY rowid LIMIT 1),(SELECT COUNT(*) FROM events) FROM inbox_size WHERE singleton=1", [], |row| {
            Ok(json!({"pending_events":row.get::<_,i64>(0)?,"pending_bytes":row.get::<_,i64>(1)?,"oldest_received_at":row.get::<_,Option<i64>>(2)?,"indexed_events":row.get::<_,i64>(3)?}))
        }).map_err(Into::into)
    }

    pub fn issues(&self, limit: usize, offset: usize) -> Result<Value> {
        let limit = limit.clamp(1, 100);
        let mut stmt = self.conn.prepare("SELECT id,title,count,first_seen,last_seen,latest_event_id FROM issues ORDER BY last_seen DESC,id DESC LIMIT ?1 OFFSET ?2")?;
        let rows = stmt.query_map(params![(limit + 1) as i64, offset as i64], issue_row)?;
        let mut items = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        let next = if items.len() > limit {
            items.pop();
            Some(offset + limit)
        } else {
            None
        };
        Ok(json!({"items": items, "next_offset": next}))
    }

    pub fn issue(&self, id: &str) -> Result<Option<Value>> {
        Ok(self.conn.query_row("SELECT id,title,count,first_seen,last_seen,latest_event_id FROM issues WHERE id=?1", [id], issue_row).optional()?)
    }

    pub fn event(&self, id: &str) -> Result<Option<Value>> {
        let payload: Option<String> = self
            .conn
            .query_row("SELECT payload FROM events WHERE id=?1", [id], |r| r.get(0))
            .optional()?;
        payload
            .map(|p| serde_json::from_str(&p).map_err(Into::into))
            .transpose()
    }
}

fn normalize(events: Vec<Value>) -> Result<Vec<(String, Value)>> {
    events
        .into_iter()
        .map(|mut event| {
            anyhow::ensure!(event.is_object(), "event must be an object");
            let id = match event.get("event_id") {
                Some(Value::String(id)) => Uuid::parse_str(id).context("invalid event_id")?,
                Some(_) => bail!("event_id must be a UUID string"),
                None => Uuid::new_v4(),
            }
            .simple()
            .to_string();
            event["event_id"] = json!(id);
            Ok((id, event))
        })
        .collect()
}

/// Validate an SDK event identity with the same parser used by persistence.
pub fn valid_event_id(value: &Value) -> bool {
    value.as_str().is_some_and(|id| Uuid::parse_str(id).is_ok())
}

fn issue_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    Ok(
        json!({"id":r.get::<_,String>(0)?,"title":r.get::<_,String>(1)?,"count":r.get::<_,i64>(2)?,
        "first_seen":r.get::<_,i64>(3)?,"last_seen":r.get::<_,i64>(4)?,"latest_event_id":r.get::<_,String>(5)?}),
    )
}

fn title(event: &Value) -> String {
    let exception = event
        .pointer("/exception/values")
        .and_then(Value::as_array)
        .and_then(|a| a.last());
    let s = if let Some(e) = exception {
        format!(
            "{}: {}",
            e["type"].as_str().unwrap_or("Error"),
            e["value"].as_str().unwrap_or("")
        )
    } else {
        event["message"]
            .as_str()
            .or_else(|| event.pointer("/logentry/formatted").and_then(Value::as_str))
            .or_else(|| event.pointer("/logentry/message").and_then(Value::as_str))
            .unwrap_or("Error event")
            .to_owned()
    };
    s.chars().take(240).collect()
}

fn fingerprint(event: &Value) -> String {
    let exceptions = event.pointer("/exception/values").and_then(Value::as_array);
    let default = if let Some(values) = exceptions {
        let keys: Vec<Value> = values
            .iter()
            .map(|e| {
                let frames = e.pointer("/stacktrace/frames").and_then(Value::as_array);
                let locations: Vec<Value> = frames
                    .into_iter()
                    .flatten()
                    .filter(|f| f["in_app"] != false)
                    .map(|f| json!([f["module"], f["filename"], f["function"]]))
                    .collect();
                if locations.is_empty() {
                    json!([e["type"], e["value"]])
                } else {
                    json!([e["type"], locations])
                }
            })
            .collect();
        json!(keys).to_string()
    } else {
        event
            .pointer("/logentry/message")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| title(event))
    };
    let parts = event["fingerprint"]
        .as_array()
        .filter(|a| !a.is_empty())
        .map(|a| {
            a.iter()
                .map(|p| {
                    if p == "{{ default }}" {
                        json!(default)
                    } else {
                        p.clone()
                    }
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| vec![json!(default)]);
    blake3::hash(
        json!(["grouping-v1", event["platform"], parts])
            .to_string()
            .as_bytes(),
    )
    .to_hex()
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counted_size_matches_compact_json_bytes() {
        for value in [
            json!(null),
            json!(true),
            json!([i64::MIN, u64::MAX, -0.0, 1.234e-200, 1.234e200]),
            json!({"中文🦀": ["\n\r\t\u{0000}\u{001f}\\\"", false, {}, []]}),
            json!({"message": "x".repeat(65536), "nested": {"tags": [1, 2, 3]}}),
        ] {
            assert_eq!(serialized_size(&value).unwrap(), value.to_string().len());
        }
        // Exercise every control byte and UTF-8 widths, including escaping boundaries.
        let text: String = (0..=1024).filter_map(char::from_u32).collect();
        let value = json!({text.clone(): text});
        assert_eq!(serialized_size(&value).unwrap(), value.to_string().len());
    }

    #[test]
    fn byte_counter_reports_overflow_without_wrapping() {
        let mut counter = ByteCounter(usize::MAX - 1);
        assert_eq!(counter.write(b"x").unwrap(), 1);
        assert!(counter.write(b"x").is_err());
        assert_eq!(counter.0, usize::MAX);
        assert_eq!(counter.write(b"").unwrap(), 0);
        counter.flush().unwrap();
    }
    #[test]
    fn durable_dedup_and_atomic_validation() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let event = json!({"event_id": "11111111111141118111111111111111", "message":"boom"});
        store.ingest(vec![event.clone()]).unwrap();
        assert_eq!(store.ingest(vec![event]).unwrap().duplicates, 1);
        assert!(
            store
                .ingest(vec![
                    json!({"message":"must roll back"}),
                    json!({"event_id":"bad"})
                ])
                .is_err()
        );
        let keys = store.credentials().unwrap();
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(
            store.issues(10, 0).unwrap()["items"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(store.issues(10, 0).unwrap()["items"][0]["count"], 1);
        assert_eq!(store.credentials().unwrap().api_token, keys.api_token);
    }
    #[test]
    fn groups_stack_despite_dynamic_message_and_respects_fingerprint() {
        let a = json!({"exception":{"values":[{"type":"Error","value":"id 123","stacktrace":{"frames":[{"filename":"main.rs","function":"run","in_app":true}]}}]}});
        let mut b = a.clone();
        b["exception"]["values"][0]["value"] = json!("id 456");
        assert_eq!(fingerprint(&a), fingerprint(&b));
        b["fingerprint"] = json!(["custom"]);
        assert_ne!(fingerprint(&a), fingerprint(&b));
    }
}

#[cfg(test)]
mod query_tests {
    use super::*;
    #[test]
    fn pagination_event_queries_and_invalid_ids() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        store.ready().unwrap();
        let result = store
            .ingest(vec![
                json!({"message":"a"}),
                json!({"message":"b"}),
                json!({"logentry":{"message":"c"}}),
            ])
            .unwrap();
        assert_eq!(result.accepted, 3);
        let page = store.issues(1, 0).unwrap();
        assert_eq!(page["next_offset"], 1);
        let last = store.issues(2, 1).unwrap();
        assert!(last["next_offset"].is_null());
        let id = page["items"][0]["id"].as_str().unwrap();
        assert_eq!(store.issue(id).unwrap().unwrap(), page["items"][0]);
        assert!(store.issue("missing").unwrap().is_none());
        assert!(store.event("missing").unwrap().is_none());
        assert_eq!(
            store.event(&result.event_ids[0]).unwrap().unwrap()["message"],
            "a"
        );
        assert!(store.ingest(vec![json!({"event_id":42})]).is_err());
        store.conn.execute_batch("PRAGMA user_version=99;").unwrap();
        drop(store);
        assert!(Store::open(dir.path()).is_err());
    }
    #[test]
    fn title_fallbacks_and_grouping_contract() {
        assert_eq!(title(&json!({})), "Error event");
        assert_eq!(
            title(&json!({"logentry":{"formatted":"formatted","message":"template"}})),
            "formatted"
        );
        assert_eq!(title(&json!({"exception":{"values":[{}]}})), "Error: ");
        assert_eq!(
            title(&json!({"message":"界".repeat(400)})).chars().count(),
            240
        );
        let base = json!({"message":"same"});
        let with_default = json!({"message":"same","fingerprint":["{{ default }}"]});
        assert_eq!(fingerprint(&base), fingerprint(&with_default));
        assert_ne!(
            fingerprint(&json!({"exception":{"values":[{"type":"A","value":"x"}]}})),
            fingerprint(&json!({"exception":{"values":[{"type":"B","value":"x"}]}}))
        );
    }
}

#[cfg(test)]
mod inbox_tests {
    use super::*;
    fn event(n: u128) -> Value {
        json!({"event_id":Uuid::from_u128(n).to_string(),"message":"burst"})
    }

    #[test]
    fn inbox_survives_restart_and_replays_once_with_receipt_time() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        assert_eq!(store.directory(), dir.path());
        let results = store
            .enqueue_batches(
                vec![vec![event(1), event(1)], vec![event(1), event(2)]],
                4096,
            )
            .unwrap();
        for result in results {
            let result = result.unwrap();
            assert_eq!((result.accepted, result.duplicates), (1, 1));
        }
        assert_eq!(store.queue_stats().unwrap()["pending_events"], 2);
        assert!(
            store.issues(10, 0).unwrap()["items"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        // Legacy synchronous ingestion must not double-count queued IDs either.
        assert_eq!(store.ingest(vec![event(1)]).unwrap().duplicates, 1);
        let received = store.queue_stats().unwrap()["oldest_received_at"].clone();
        drop(store);
        let mut store = Store::open(dir.path()).unwrap();
        assert_eq!(store.drain_pending(0).unwrap(), 0);
        assert_eq!(store.drain_pending(1).unwrap(), 1);
        assert_eq!(store.drain_pending(20).unwrap(), 1);
        assert_eq!(store.drain_pending(20).unwrap(), 0);
        let issue = &store.issues(10, 0).unwrap()["items"][0];
        assert_eq!(issue["count"], 2);
        assert_eq!(issue["first_seen"], received);
        assert_eq!(
            store.queue_stats().unwrap(),
            json!({"pending_events":0,"pending_bytes":0,"oldest_received_at":null,"indexed_events":2})
        );
        assert_eq!(
            store
                .enqueue_batches(vec![vec![event(1)]], 0)
                .unwrap()
                .remove(0)
                .unwrap()
                .duplicates,
            1
        );
    }

    #[test]
    fn capacity_is_atomic_per_batch_and_validation_is_atomic_per_group() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let bytes = normalize(vec![event(1)]).unwrap()[0].1.to_string().len() as u64;
        let mut result = store
            .enqueue_batches(
                vec![vec![event(1), event(2)], vec![event(3)], vec![event(4)]],
                bytes,
            )
            .unwrap()
            .into_iter();
        assert!(result.next().unwrap().is_err());
        assert_eq!(result.next().unwrap().unwrap().accepted, 1);
        assert!(result.next().unwrap().is_err());
        assert_eq!(store.queue_stats().unwrap()["pending_bytes"], bytes);
        assert_eq!(
            store
                .enqueue_batches(vec![vec![event(3)]], 0)
                .unwrap()
                .remove(0)
                .unwrap()
                .duplicates,
            1
        );
        assert!(
            store
                .enqueue_batches(vec![vec![event(5)], vec![json!({"event_id":"bad"})]], 4096)
                .is_err()
        );
        assert!(
            store
                .enqueue_batches(vec![vec![json!(null)]], 4096)
                .is_err()
        );
        assert_eq!(store.queue_stats().unwrap()["pending_events"], 1);
        store.drain_pending(10).unwrap();
        assert!(
            store
                .event(&Uuid::from_u128(1).simple().to_string())
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .event(&Uuid::from_u128(5).simple().to_string())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .enqueue_batches(vec![vec![event(4)]], bytes)
                .unwrap()
                .remove(0)
                .unwrap()
                .accepted,
            1
        );
    }

    #[test]
    fn failed_indexing_rolls_back_deletion_counts_and_partial_indexing() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        // Warm every indexing statement before schema invalidation and failure.
        store.enqueue_batches(vec![vec![event(0)]], 4096).unwrap();
        assert_eq!(store.drain_pending(10).unwrap(), 1);
        let issues_before = store.issues(10, 0).unwrap();
        store
            .enqueue_batches(vec![vec![event(1), event(2)]], 4096)
            .unwrap();
        let before = store.queue_stats().unwrap();
        store.conn.execute_batch("CREATE TRIGGER fail_index BEFORE INSERT ON events WHEN NEW.id='00000000000000000000000000000002' BEGIN SELECT RAISE(ABORT,'simulated write failure'); END;").unwrap();
        assert!(store.drain_pending(10).is_err());
        assert_eq!(store.queue_stats().unwrap(), before);
        assert_eq!(store.issues(10, 0).unwrap(), issues_before);
        store
            .conn
            .execute_batch("DROP TRIGGER fail_index;")
            .unwrap();
        assert_eq!(store.drain_pending(10).unwrap(), 2);
        assert_eq!(store.issues(10, 0).unwrap()["items"][0]["count"], 3);
    }

    #[test]
    fn failed_group_commit_exposes_no_partial_receipts() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        // Reuse cached statements across both successful and aborted transactions.
        store.enqueue_batches(vec![vec![event(0)]], 4096).unwrap();
        let before = store.queue_stats().unwrap();
        store.conn.execute_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON inbox WHEN NEW.id='00000000000000000000000000000002' BEGIN SELECT RAISE(ABORT,'simulated disk error'); END;").unwrap();
        assert!(
            store
                .enqueue_batches(vec![vec![event(1)], vec![event(2)]], 4096)
                .is_err()
        );
        assert_eq!(store.queue_stats().unwrap(), before);
        store
            .conn
            .execute_batch("DROP TRIGGER fail_receipt;")
            .unwrap();
        assert_eq!(
            store
                .enqueue_batches(vec![vec![event(1), event(2)]], 4096)
                .unwrap()
                .remove(0)
                .unwrap()
                .accepted,
            2
        );
    }

    #[test]
    fn repeated_transactions_rebind_payloads_and_limits_even_with_cache_eviction() {
        for capacity in [1, 16] {
            let dir = tempfile::tempdir().unwrap();
            let mut store = Store::open(dir.path()).unwrap();
            store.conn.set_prepared_statement_cache_capacity(capacity);
            for round in 0..3 {
                let events = (1..=3)
                    .map(|offset| {
                        let mut item = event(round * 3 + offset);
                        item["extra"] =
                            json!({"text": "é\\\"".repeat(offset as usize * 100), "round": round});
                        item
                    })
                    .collect::<Vec<_>>();
                let expected = normalize(events.clone()).unwrap();
                let result = store
                    .enqueue_batches(vec![events], 65536)
                    .unwrap()
                    .remove(0)
                    .unwrap();
                assert_eq!((result.accepted, result.duplicates), (3, 0));
                // Rebind SELECT LIMIT while additional receipts remain pending.
                assert_eq!(store.drain_pending(1).unwrap(), 1);
                assert_eq!(store.drain_pending(0).unwrap(), 0);
                assert_eq!(store.drain_pending(10).unwrap(), 2);
                for (id, payload) in expected {
                    assert_eq!(store.event(&id).unwrap(), Some(payload));
                }
                assert_eq!(store.queue_stats().unwrap()["pending_bytes"], 0);
                assert_eq!(
                    store.issues(10, 0).unwrap()["items"][0]["count"],
                    ((round + 1) * 3) as u64
                );
            }
        }
    }

    #[test]
    fn separate_admission_and_indexer_connections_preserve_all_events() {
        let dir = tempfile::tempdir().unwrap();
        let mut admission = Store::open(dir.path()).unwrap();
        let mut indexer = Store::open(dir.path()).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for n in 1..=100 {
                    let result = admission
                        .enqueue_batches(vec![vec![event(n)]], 1024 * 1024)
                        .unwrap()
                        .remove(0)
                        .unwrap();
                    assert_eq!(result.accepted, 1);
                }
            });
            scope.spawn(|| {
                for _ in 0..100 {
                    indexer.drain_pending(3).unwrap();
                    std::thread::yield_now();
                }
            });
        });
        while indexer.drain_pending(3).unwrap() != 0 {}
        assert_eq!(admission.queue_stats().unwrap()["pending_events"], 0);
        assert_eq!(admission.queue_stats().unwrap()["indexed_events"], 100);
        assert_eq!(admission.issues(10, 0).unwrap()["items"][0]["count"], 100);
    }

    #[test]
    fn indexing_limits_buffered_payload_bytes_and_makes_progress() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let events = (1..=20)
            .map(|n| {
                let mut item = event(n);
                item["extra"] = json!("x".repeat(256 * 1024 - 128));
                item
            })
            .collect::<Vec<_>>();
        let bytes = normalize(vec![events[0].clone()]).unwrap()[0]
            .1
            .to_string()
            .len();
        let expected = MAX_INDEX_BATCH_BYTES / bytes;
        assert!(expected < events.len());
        store
            .enqueue_batches(vec![events], 16 * 1024 * 1024)
            .unwrap();
        assert_eq!(store.drain_pending(256).unwrap(), expected);
        assert_eq!(
            store.queue_stats().unwrap()["pending_events"],
            20 - expected
        );
        assert_eq!(store.drain_pending(256).unwrap(), 20 - expected);
        assert_eq!(store.queue_stats().unwrap()["indexed_events"], 20);
        assert_eq!(store.issues(10, 0).unwrap()["items"][0]["count"], 20);
        // Direct catalog callers can exceed the HTTP event limit; still ensure progress.
        let mut giant = event(21);
        giant["extra"] = json!("x".repeat(MAX_INDEX_BATCH_BYTES + 1));
        store
            .enqueue_batches(vec![vec![giant, event(22)]], 16 * 1024 * 1024)
            .unwrap();
        assert_eq!(store.drain_pending(256).unwrap(), 1);
        assert_eq!(store.drain_pending(256).unwrap(), 1);
        assert_eq!(store.queue_stats().unwrap()["pending_events"], 0);
        assert_eq!(store.queue_stats().unwrap()["indexed_events"], 22);
    }

    #[test]
    fn configurable_index_budget_obeys_exact_bytes_and_preserves_progress() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let events = normalize((1..=6).map(event).collect())
            .unwrap()
            .into_iter()
            .map(|(_, event)| event)
            .collect::<Vec<_>>();
        let bytes = normalize(vec![events[0].clone()]).unwrap()[0]
            .1
            .to_string()
            .len();
        assert!(events.iter().all(|event| event.to_string().len() == bytes));
        store.enqueue_batches(vec![events], 4096).unwrap();
        let before = store.queue_stats().unwrap();
        for invalid in [0, MAX_INDEX_BATCH_BYTES + 1, usize::MAX] {
            assert!(store.drain_pending_with_byte_limit(256, invalid).is_err());
            assert_eq!(store.queue_stats().unwrap(), before);
        }
        assert_eq!(store.drain_pending_with_byte_limit(0, 1).unwrap(), 0);
        assert_eq!(
            store.drain_pending_with_byte_limit(256, bytes * 2).unwrap(),
            2
        );
        assert_eq!(
            store
                .drain_pending_with_byte_limit(256, bytes * 2 - 1)
                .unwrap(),
            1
        );
        assert_eq!(store.drain_pending_with_byte_limit(256, 1).unwrap(), 1);
        assert_eq!(
            store.drain_pending_with_byte_limit(1, bytes * 2).unwrap(),
            1
        );
        assert_eq!(store.drain_pending_with_byte_limit(256, bytes).unwrap(), 1);
        assert_eq!(store.drain_pending_with_byte_limit(256, 1).unwrap(), 0);
        assert_eq!(store.queue_stats().unwrap()["pending_events"], 0);
        assert_eq!(store.queue_stats().unwrap()["indexed_events"], 6);
        assert_eq!(store.issues(10, 0).unwrap()["items"][0]["count"], 6);
        for id in 1..=6 {
            assert_eq!(
                store
                    .event(&Uuid::from_u128(id).simple().to_string())
                    .unwrap(),
                Some(normalize(vec![event(id)]).unwrap().remove(0).1)
            );
        }
    }

    #[test]
    fn full_inbox_accepts_only_duplicates_and_rejects_mixed_batch_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        let bytes = normalize(vec![event(1)]).unwrap()[0].1.to_string().len() as u64;
        store.ingest(vec![event(2)]).unwrap();
        store.enqueue_batches(vec![vec![event(1)]], bytes).unwrap();
        let stats = store.queue_stats().unwrap();
        let mut results = store
            .enqueue_batches(
                vec![vec![event(1), event(2)], vec![event(1), event(3), event(2)]],
                bytes,
            )
            .unwrap()
            .into_iter();
        let duplicate = results.next().unwrap().unwrap();
        assert_eq!((duplicate.accepted, duplicate.duplicates), (0, 2));
        assert!(results.next().unwrap().is_err());
        assert_eq!(store.queue_stats().unwrap(), stats);
        store.drain_pending(10).unwrap();
        assert!(
            store
                .event(&Uuid::from_u128(3).simple().to_string())
                .unwrap()
                .is_none()
        );
        assert_eq!(store.issues(10, 0).unwrap()["items"][0]["count"], 2);
    }

    #[test]
    fn migration_preserves_v1_credentials_and_events() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        store.ingest(vec![event(1)]).unwrap();
        let token = store.credentials().unwrap().api_token;
        store
            .conn
            .execute_batch("DROP TABLE inbox; DROP TABLE inbox_size; PRAGMA user_version=1;")
            .unwrap();
        drop(store);
        let mut store = Store::open(dir.path()).unwrap();
        assert_eq!(store.credentials().unwrap().api_token, token);
        assert_eq!(store.queue_stats().unwrap()["indexed_events"], 1);
        assert_eq!(
            store
                .enqueue_batches(vec![vec![event(1), event(2)]], 4096)
                .unwrap()
                .remove(0)
                .unwrap()
                .duplicates,
            1
        );
        assert_eq!(store.drain_pending(10).unwrap(), 1);
        assert_eq!(store.issues(10, 0).unwrap()["items"][0]["count"], 2);
        assert_eq!(
            store
                .conn
                .query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
                .unwrap(),
            2
        );
    }

    #[test]
    fn diagnostics_are_opt_in_and_failed_writes_clear_samples() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        store.enqueue_batches(vec![vec![event(1)]], 4096).unwrap();
        assert!(store.last_write_diagnostics().is_none());
        store.enable_write_diagnostics();
        store.enqueue_batches(vec![vec![event(2)]], 4096).unwrap();
        assert_eq!(store.last_write_diagnostics().unwrap().operation, "enqueue");
        assert!(
            store
                .enqueue_batches(vec![vec![json!(null)]], 4096)
                .is_err()
        );
        assert!(store.last_write_diagnostics().is_none());
        store.drain_pending(1).unwrap();
        let sample = store.last_write_diagnostics().unwrap();
        assert_eq!(sample.operation, "drain");
        assert_eq!(sample.normalization, Duration::ZERO);
        store
            .conn
            .execute("UPDATE inbox SET payload='broken'", [])
            .unwrap();
        let before = store.queue_stats().unwrap();
        assert!(store.drain_pending(64).is_err());
        assert!(store.last_write_diagnostics().is_none());
        assert_eq!(store.queue_stats().unwrap(), before);
    }

    #[test]
    fn explicit_checkpoint_preserves_full_durability_and_receipts() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        assert_eq!(store.wal_autocheckpoint().unwrap(), 1000);
        assert!(store.set_wal_autocheckpoint(u32::MAX).is_err());
        assert_eq!(store.wal_autocheckpoint().unwrap(), 1000);
        store.set_wal_autocheckpoint(0).unwrap();
        assert_eq!(store.wal_autocheckpoint().unwrap(), 0);
        assert_eq!(
            store
                .conn
                .query_row("PRAGMA synchronous", [], |r| r.get::<_, u32>(0))
                .unwrap(),
            2
        );
        store.enqueue_batches(vec![vec![event(1)]], 4096).unwrap();
        let before = store.queue_stats().unwrap();
        let checkpoint = store.checkpoint_passive().unwrap();
        assert_eq!(checkpoint.busy, 0);
        assert!(checkpoint.log_pages >= 0);
        assert_eq!(checkpoint.log_pages, checkpoint.checkpointed_pages);
        assert_eq!(store.queue_stats().unwrap(), before);
        drop(store);
        let mut reopened = Store::open(dir.path()).unwrap();
        assert_eq!(reopened.wal_autocheckpoint().unwrap(), 1000);
        assert_eq!(reopened.drain_pending(64).unwrap(), 1);
        assert!(
            reopened
                .event(&Uuid::from_u128(1).simple().to_string())
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn passive_checkpoint_reports_partial_progress_with_a_pinned_reader() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        store.set_wal_autocheckpoint(0).unwrap();
        store.enqueue_batches(vec![vec![event(1)]], 4096).unwrap();
        let reader = Connection::open(dir.path().join("oxiscope.sqlite")).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        assert_eq!(
            reader
                .query_row("SELECT count(*) FROM inbox", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        store.enqueue_batches(vec![vec![event(2)]], 4096).unwrap();
        let partial = store.checkpoint_passive().unwrap();
        assert_eq!(partial.busy, 0);
        assert!(partial.checkpointed_pages < partial.log_pages);
        reader.execute_batch("ROLLBACK").unwrap();
        let complete = store.checkpoint_passive().unwrap();
        assert_eq!(complete.busy, 0);
        assert_eq!(complete.checkpointed_pages, complete.log_pages);
        assert_eq!(store.queue_stats().unwrap()["pending_events"], 2);
    }
}
