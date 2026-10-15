//! SQLite POC store. One project, durable atomic batches and idempotent event IDs.
use anyhow::{Context, Result, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::{fs::OpenOptions, path::Path, time::Duration};
use uuid::Uuid;

pub struct Store {
    conn: Connection,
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
        if version > 1 {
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
            PRAGMA user_version=1;")?;
        for key in ["ingest_key", "api_token"] {
            let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
            tx.execute(
                "INSERT OR IGNORE INTO settings VALUES (?1, ?2)",
                params![key, token],
            )?;
        }
        tx.commit()?;
        Ok(Self { conn })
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
        // Validate the whole batch before writing; a bad ID never partially commits.
        let events = events
            .into_iter()
            .map(|mut e| {
                anyhow::ensure!(e.is_object(), "event must be an object");
                let id = match e.get("event_id") {
                    Some(Value::String(id)) => Uuid::parse_str(id).context("invalid event_id")?,
                    Some(_) => bail!("event_id must be a UUID string"),
                    None => Uuid::new_v4(),
                }
                .simple()
                .to_string();
                e["event_id"] = json!(id);
                Ok((id, e))
            })
            .collect::<Result<Vec<_>>>()?;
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
                .query_row("SELECT 1 FROM events WHERE id=?1", [&id], |_| Ok(()))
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
