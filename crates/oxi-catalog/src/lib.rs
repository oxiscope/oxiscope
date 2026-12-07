//! SQLite POC store. Durable atomic error batches, multi-project registry,
//! unified error+performance issues with regression detection, release health,
//! cron monitors, structured logs, and schema-v5 APM rollups + Zstd exemplar traces.
pub mod agg_trace;
pub mod apm;
pub mod logs;
pub mod trends;

use anyhow::{Context, Result, bail, ensure};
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
    pub(crate) high_allocations_warn: u64,
    pub(crate) high_allocations_critical: u64,
}

fn default_alloc_thresholds_from_env() -> (u64, u64) {
    let warn = std::env::var("OXISCOPE_HIGH_ALLOCATIONS_WARN")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(apm::HIGH_ALLOCATIONS_WARN);
    let crit = std::env::var("OXISCOPE_HIGH_ALLOCATIONS_CRITICAL")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(apm::HIGH_ALLOCATIONS_CRITICAL);
    let critical = if warn > 0 { crit.max(warn) } else { crit };
    (warn, critical)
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

#[derive(Clone, Debug, Serialize)]
pub struct IssueAlert {
    pub kind: &'static str,
    pub issue: Value,
}

#[derive(Clone, Debug)]
pub struct ForwardOutboxRow {
    pub id: i64,
    pub payload: String,
    pub event_count: u64,
    pub attempts: u32,
}

#[derive(Clone, Debug)]
pub struct IssueListQuery {
    pub project_id: Option<i64>,
    pub status: Option<String>,
    pub category: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

pub(crate) struct UpsertIssueParams<'a> {
    pub id: &'a str,
    pub project_id: i64,
    pub category: &'a str,
    pub title: &'a str,
    pub level: &'a str,
    pub platform: &'a str,
    pub culprit: Option<&'a str>,
    pub delta_count: i64,
    pub seen_at: i64,
    pub latest_event_id: &'a str,
}

fn has_column(tx: &rusqlite::Transaction<'_>, table: &str, column: &str) -> Result<bool> {
    let mut info = tx.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols = info
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(cols.iter().any(|c| c == column))
}

fn ensure_column(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    column: &str,
    decl: &str,
) -> Result<()> {
    if !has_column(tx, table, column)? {
        tx.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {decl};"))?;
    }
    Ok(())
}

fn rename_column_if_exists(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    old_col: &str,
    new_col: &str,
) -> Result<()> {
    if has_column(tx, table, old_col)? && !has_column(tx, table, new_col)? {
        tx.execute_batch(&format!(
            "ALTER TABLE {table} RENAME COLUMN {old_col} TO {new_col};"
        ))?;
    }
    Ok(())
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
        if version > 9 {
            bail!("database schema is newer than this binary");
        }
        if version < 9 {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            tx.execute_batch("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS issues (
                id TEXT PRIMARY KEY, title TEXT NOT NULL, count INTEGER NOT NULL,
                first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL, latest_event_id TEXT NOT NULL,
                project_id INTEGER NOT NULL DEFAULT 1,
                category TEXT NOT NULL DEFAULT 'error',
                status TEXT NOT NULL DEFAULT 'unresolved',
                level TEXT NOT NULL DEFAULT 'error',
                platform TEXT NOT NULL DEFAULT 'unknown',
                culprit TEXT,
                regression_count INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY, issue_id TEXT NOT NULL REFERENCES issues(id),
                received_at INTEGER NOT NULL, payload TEXT NOT NULL, trace_id TEXT,
                project_id INTEGER NOT NULL DEFAULT 1);
            CREATE INDEX IF NOT EXISTS issues_recent ON issues(last_seen DESC, id DESC);
            CREATE INDEX IF NOT EXISTS events_issue ON events(issue_id, received_at DESC);
            CREATE TABLE IF NOT EXISTS inbox (
                id TEXT PRIMARY KEY, received_at INTEGER NOT NULL, payload TEXT NOT NULL,
                bytes INTEGER NOT NULL, project_id INTEGER NOT NULL DEFAULT 1);
            CREATE TABLE IF NOT EXISTS inbox_size (singleton INTEGER PRIMARY KEY CHECK(singleton=1), events INTEGER NOT NULL, bytes INTEGER NOT NULL);
            INSERT OR IGNORE INTO inbox_size VALUES (1, 0, 0);
            CREATE TRIGGER IF NOT EXISTS inbox_insert AFTER INSERT ON inbox BEGIN UPDATE inbox_size SET events=events+1,bytes=bytes+NEW.bytes WHERE singleton=1; END;
            CREATE TRIGGER IF NOT EXISTS inbox_delete AFTER DELETE ON inbox BEGIN UPDATE inbox_size SET events=events-1,bytes=bytes-OLD.bytes WHERE singleton=1; END;
            CREATE TABLE IF NOT EXISTS projects (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                slug TEXT NOT NULL UNIQUE,
                name TEXT NOT NULL,
                ingest_key TEXT NOT NULL UNIQUE,
                created_at INTEGER NOT NULL,
                endpoint_naming TEXT NOT NULL DEFAULT 'handler');
            CREATE TABLE IF NOT EXISTS apm_rollups_1m (
                project_id INTEGER NOT NULL,
                environment TEXT NOT NULL,
                transaction_name TEXT NOT NULL,
                op TEXT NOT NULL,
                platform TEXT NOT NULL DEFAULT 'unknown',
                bucket_minute INTEGER NOT NULL,
                count INTEGER NOT NULL,
                error_count INTEGER NOT NULL,
                n_plus_one_count INTEGER NOT NULL,
                sum_duration_us INTEGER NOT NULL,
                sum_db_us INTEGER NOT NULL,
                sum_view_us INTEGER NOT NULL,
                sum_cache_us INTEGER NOT NULL,
                sum_http_us INTEGER NOT NULL,
                sum_app_us INTEGER NOT NULL,
                sum_allocations INTEGER NOT NULL,
                approx_alloc_count INTEGER NOT NULL DEFAULT 0,
                sum_gc_us INTEGER NOT NULL DEFAULT 0,
                weighted_count REAL NOT NULL DEFAULT 0.0,
                weighted_error_count REAL NOT NULL DEFAULT 0.0,
                weighted_n_plus_one_count REAL NOT NULL DEFAULT 0.0,
                weighted_duration_us REAL NOT NULL DEFAULT 0.0,
                weighted_db_us REAL NOT NULL DEFAULT 0.0,
                weighted_view_us REAL NOT NULL DEFAULT 0.0,
                weighted_cache_us REAL NOT NULL DEFAULT 0.0,
                weighted_http_us REAL NOT NULL DEFAULT 0.0,
                weighted_app_us REAL NOT NULL DEFAULT 0.0,
                weighted_allocations REAL NOT NULL DEFAULT 0.0,
                weighted_gc_us REAL NOT NULL DEFAULT 0.0,
                handler_name TEXT,
                route_name TEXT,
                histogram BLOB NOT NULL,
                PRIMARY KEY(project_id, environment, transaction_name, op, bucket_minute));
            CREATE INDEX IF NOT EXISTS apm_rollups_time ON apm_rollups_1m(project_id, bucket_minute DESC);
            CREATE TABLE IF NOT EXISTS apm_sql_rollups_1m (
                project_id INTEGER NOT NULL,
                environment TEXT NOT NULL,
                transaction_name TEXT NOT NULL,
                sql_fingerprint TEXT NOT NULL,
                bucket_minute INTEGER NOT NULL,
                sample_sql TEXT NOT NULL,
                source_location TEXT,
                call_stack_json TEXT,
                exec_count INTEGER NOT NULL,
                tx_count INTEGER NOT NULL,
                n_plus_one_tx_count INTEGER NOT NULL,
                sum_duration_us INTEGER NOT NULL,
                weighted_exec_count REAL NOT NULL DEFAULT 0.0,
                weighted_tx_count REAL NOT NULL DEFAULT 0.0,
                weighted_n_plus_one_tx_count REAL NOT NULL DEFAULT 0.0,
                weighted_duration_us REAL NOT NULL DEFAULT 0.0,
                PRIMARY KEY(project_id, environment, transaction_name, sql_fingerprint, bucket_minute));
            CREATE INDEX IF NOT EXISTS apm_sql_time ON apm_sql_rollups_1m(project_id, bucket_minute DESC);
            CREATE TABLE IF NOT EXISTS apm_traces (
                event_id TEXT PRIMARY KEY,
                project_id INTEGER NOT NULL,
                trace_id TEXT,
                transaction_name TEXT NOT NULL,
                environment TEXT NOT NULL,
                release_name TEXT,
                platform TEXT NOT NULL DEFAULT 'unknown',
                op TEXT NOT NULL,
                status TEXT NOT NULL,
                timestamp_ms INTEGER NOT NULL,
                duration_us INTEGER NOT NULL,
                db_us INTEGER NOT NULL,
                view_us INTEGER NOT NULL,
                cache_us INTEGER NOT NULL,
                http_us INTEGER NOT NULL,
                app_us INTEGER NOT NULL,
                span_count INTEGER NOT NULL,
                allocations INTEGER NOT NULL DEFAULT 0,
                allocations_approximate INTEGER NOT NULL DEFAULT 0,
                gc_us INTEGER NOT NULL DEFAULT 0,
                has_n_plus_one INTEGER NOT NULL,
                sample_reason TEXT NOT NULL,
                sample_weight REAL NOT NULL DEFAULT 1.0,
                handler_name TEXT,
                route_name TEXT,
                payload_zstd BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS forward_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                payload TEXT NOT NULL,
                event_count INTEGER NOT NULL,
                bytes INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_ms INTEGER NOT NULL DEFAULT 0,
                created_at_ms INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS forward_outbox_next ON forward_outbox(next_attempt_ms, id);
            CREATE INDEX IF NOT EXISTS apm_traces_lookup ON apm_traces(project_id, transaction_name, timestamp_ms DESC);
            CREATE INDEX IF NOT EXISTS apm_traces_trace_id ON apm_traces(trace_id) WHERE trace_id IS NOT NULL;
            CREATE TABLE IF NOT EXISTS apm_deploys (
                project_id INTEGER NOT NULL,
                environment TEXT NOT NULL,
                release_name TEXT NOT NULL,
                first_seen_ms INTEGER NOT NULL,
                last_seen_ms INTEGER NOT NULL,
                deployed_at_ms INTEGER NOT NULL,
                git_sha TEXT,
                description TEXT,
                source TEXT NOT NULL DEFAULT 'auto',
                tx_count INTEGER NOT NULL DEFAULT 0,
                error_count INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(project_id, environment, release_name));
            CREATE INDEX IF NOT EXISTS apm_deploys_time ON apm_deploys(project_id, deployed_at_ms DESC);
            CREATE TABLE IF NOT EXISTS apm_profiles (
                profile_id TEXT PRIMARY KEY,
                project_id INTEGER NOT NULL,
                transaction_id TEXT,
                trace_id TEXT,
                transaction_name TEXT NOT NULL,
                environment TEXT NOT NULL,
                release_name TEXT,
                platform TEXT NOT NULL DEFAULT 'unknown',
                timestamp_ms INTEGER NOT NULL,
                duration_us INTEGER NOT NULL,
                sample_count INTEGER NOT NULL,
                top_function TEXT,
                payload_zstd BLOB NOT NULL);
            CREATE INDEX IF NOT EXISTS apm_profiles_lookup ON apm_profiles(project_id, transaction_name, timestamp_ms DESC);
            CREATE INDEX IF NOT EXISTS apm_profiles_tx_id ON apm_profiles(transaction_id) WHERE transaction_id IS NOT NULL;
            CREATE INDEX IF NOT EXISTS apm_profiles_trace_id ON apm_profiles(trace_id) WHERE trace_id IS NOT NULL;
            CREATE TABLE IF NOT EXISTS client_reports_1m (
                project_id INTEGER NOT NULL,
                bucket_minute INTEGER NOT NULL,
                reason TEXT NOT NULL,
                category TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                PRIMARY KEY(project_id, bucket_minute, reason, category));
            CREATE TABLE IF NOT EXISTS release_health_1m (
                project_id INTEGER NOT NULL,
                environment TEXT NOT NULL,
                release_name TEXT NOT NULL,
                bucket_minute INTEGER NOT NULL,
                total_sessions INTEGER NOT NULL,
                errored_sessions INTEGER NOT NULL,
                crashed_sessions INTEGER NOT NULL,
                abnormal_sessions INTEGER NOT NULL,
                PRIMARY KEY(project_id, environment, release_name, bucket_minute));
            CREATE INDEX IF NOT EXISTS release_health_time ON release_health_1m(project_id, bucket_minute DESC);
            CREATE TABLE IF NOT EXISTS cron_monitors (
                project_id INTEGER NOT NULL,
                monitor_slug TEXT NOT NULL,
                environment TEXT NOT NULL,
                schedule_type TEXT,
                schedule_value TEXT,
                last_status TEXT NOT NULL,
                last_checkin_ms INTEGER NOT NULL,
                last_duration_ms REAL,
                ok_count INTEGER NOT NULL DEFAULT 0,
                error_count INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(project_id, monitor_slug, environment));
            CREATE TABLE IF NOT EXISTS cron_checkins (
                check_in_id TEXT PRIMARY KEY,
                project_id INTEGER NOT NULL,
                monitor_slug TEXT NOT NULL,
                environment TEXT NOT NULL,
                release_name TEXT,
                status TEXT NOT NULL,
                duration_ms REAL,
                timestamp_ms INTEGER NOT NULL);
            CREATE INDEX IF NOT EXISTS cron_checkins_lookup ON cron_checkins(project_id, monitor_slug, timestamp_ms DESC);
            CREATE TABLE IF NOT EXISTS logs (
                id TEXT PRIMARY KEY,
                project_id INTEGER NOT NULL DEFAULT 1,
                timestamp_ms INTEGER NOT NULL,
                level TEXT NOT NULL,
                severity_number INTEGER NOT NULL,
                service_name TEXT NOT NULL,
                environment TEXT NOT NULL,
                release_name TEXT,
                trace_id TEXT,
                span_id TEXT,
                pattern_fingerprint TEXT NOT NULL,
                pattern_template TEXT NOT NULL,
                body TEXT NOT NULL,
                attributes_json TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS logs_project_time ON logs(project_id, timestamp_ms DESC);
            CREATE INDEX IF NOT EXISTS logs_trace_id ON logs(trace_id, timestamp_ms ASC) WHERE trace_id IS NOT NULL;
            CREATE INDEX IF NOT EXISTS logs_pattern_time ON logs(project_id, pattern_fingerprint, timestamp_ms DESC);
            CREATE TABLE IF NOT EXISTS apm_segment_rollups_1m (
                project_id INTEGER NOT NULL,
                environment TEXT NOT NULL,
                transaction_name TEXT NOT NULL,
                segment TEXT NOT NULL,
                bucket_minute INTEGER NOT NULL,
                count INTEGER NOT NULL,
                sum_duration_us INTEGER NOT NULL,
                weighted_count REAL NOT NULL DEFAULT 0.0,
                weighted_duration_us REAL NOT NULL DEFAULT 0.0,
                histogram BLOB NOT NULL,
                PRIMARY KEY(project_id, environment, transaction_name, segment, bucket_minute));
            CREATE INDEX IF NOT EXISTS apm_segment_time ON apm_segment_rollups_1m(project_id, bucket_minute DESC);
            CREATE TABLE IF NOT EXISTS log_rollups_1m (
                project_id INTEGER NOT NULL,
                environment TEXT NOT NULL,
                service_name TEXT NOT NULL,
                level TEXT NOT NULL,
                pattern_fingerprint TEXT NOT NULL,
                bucket_minute INTEGER NOT NULL,
                sample_template TEXT NOT NULL,
                sample_body TEXT NOT NULL,
                sample_trace_id TEXT,
                count INTEGER NOT NULL,
                PRIMARY KEY(project_id, environment, service_name, level, pattern_fingerprint, bucket_minute));
            CREATE INDEX IF NOT EXISTS log_rollups_time ON log_rollups_1m(project_id, bucket_minute DESC);")?;
            ensure_column(&tx, "events", "trace_id", "TEXT")?;
            ensure_column(&tx, "events", "project_id", "INTEGER NOT NULL DEFAULT 1")?;
            ensure_column(&tx, "inbox", "project_id", "INTEGER NOT NULL DEFAULT 1")?;
            ensure_column(&tx, "issues", "project_id", "INTEGER NOT NULL DEFAULT 1")?;
            ensure_column(&tx, "issues", "category", "TEXT NOT NULL DEFAULT 'error'")?;
            ensure_column(
                &tx,
                "issues",
                "status",
                "TEXT NOT NULL DEFAULT 'unresolved'",
            )?;
            ensure_column(&tx, "issues", "level", "TEXT NOT NULL DEFAULT 'error'")?;
            ensure_column(&tx, "issues", "platform", "TEXT NOT NULL DEFAULT 'unknown'")?;
            ensure_column(&tx, "issues", "culprit", "TEXT")?;
            ensure_column(
                &tx,
                "issues",
                "regression_count",
                "INTEGER NOT NULL DEFAULT 0",
            )?;
            ensure_column(
                &tx,
                "apm_rollups_1m",
                "platform",
                "TEXT NOT NULL DEFAULT 'unknown'",
            )?;
            ensure_column(
                &tx,
                "apm_traces",
                "platform",
                "TEXT NOT NULL DEFAULT 'unknown'",
            )?;
            ensure_column(&tx, "apm_sql_rollups_1m", "call_stack_json", "TEXT")?;
            ensure_column(&tx, "apm_traces", "segment", "TEXT NOT NULL DEFAULT 'ok'")?;
            ensure_column(
                &tx,
                "apm_traces",
                "allocations",
                "INTEGER NOT NULL DEFAULT 0",
            )?;
            ensure_column(
                &tx,
                "apm_traces",
                "allocations_approximate",
                "INTEGER NOT NULL DEFAULT 0",
            )?;
            ensure_column(&tx, "apm_traces", "gc_us", "INTEGER NOT NULL DEFAULT 0")?;
            ensure_column(
                &tx,
                "apm_rollups_1m",
                "approx_alloc_count",
                "INTEGER NOT NULL DEFAULT 0",
            )?;
            ensure_column(
                &tx,
                "apm_rollups_1m",
                "sum_gc_us",
                "INTEGER NOT NULL DEFAULT 0",
            )?;
            ensure_column(
                &tx,
                "projects",
                "endpoint_naming",
                "TEXT NOT NULL DEFAULT 'handler'",
            )?;
            for col in [
                "weighted_count",
                "weighted_error_count",
                "weighted_n_plus_one_count",
                "weighted_duration_us",
                "weighted_db_us",
                "weighted_view_us",
                "weighted_cache_us",
                "weighted_http_us",
                "weighted_app_us",
                "weighted_allocations",
                "weighted_gc_us",
            ] {
                ensure_column(&tx, "apm_rollups_1m", col, "REAL NOT NULL DEFAULT 0.0")?;
            }
            ensure_column(&tx, "apm_rollups_1m", "handler_name", "TEXT")?;
            ensure_column(&tx, "apm_rollups_1m", "route_name", "TEXT")?;
            ensure_column(
                &tx,
                "apm_segment_rollups_1m",
                "weighted_count",
                "REAL NOT NULL DEFAULT 0.0",
            )?;
            ensure_column(
                &tx,
                "apm_segment_rollups_1m",
                "weighted_duration_us",
                "REAL NOT NULL DEFAULT 0.0",
            )?;
            for col in [
                "weighted_exec_count",
                "weighted_tx_count",
                "weighted_n_plus_one_tx_count",
                "weighted_duration_us",
            ] {
                ensure_column(&tx, "apm_sql_rollups_1m", col, "REAL NOT NULL DEFAULT 0.0")?;
            }
            ensure_column(
                &tx,
                "apm_traces",
                "sample_weight",
                "REAL NOT NULL DEFAULT 1.0",
            )?;
            ensure_column(&tx, "apm_traces", "handler_name", "TEXT")?;
            ensure_column(&tx, "apm_traces", "route_name", "TEXT")?;
            rename_column_if_exists(&tx, "apm_rollups_1m", "sum_ruby_us", "sum_app_us")?;
            rename_column_if_exists(&tx, "apm_traces", "ruby_us", "app_us")?;
            tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS events_trace ON events(trace_id) WHERE trace_id IS NOT NULL;
             CREATE INDEX IF NOT EXISTS issues_filter ON issues(project_id, status, category, last_seen DESC);
             PRAGMA user_version=9;",
        )?;
            for key in ["ingest_key", "api_token"] {
                let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
                tx.execute(
                    "INSERT OR IGNORE INTO settings VALUES (?1, ?2)",
                    params![key, token],
                )?;
            }
            let default_ingest_key: String = tx.query_row(
                "SELECT value FROM settings WHERE key='ingest_key'",
                [],
                |r| r.get(0),
            )?;
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis() as i64;
            tx.execute(
                "INSERT OR IGNORE INTO projects (id, slug, name, ingest_key, created_at) VALUES (1, 'default', 'Default', ?1, ?2)",
                params![default_ingest_key, now_ms],
            )?;
            tx.commit()?;
        }
        let (high_allocations_warn, high_allocations_critical) =
            default_alloc_thresholds_from_env();
        Ok(Self {
            conn,
            directory: dir.to_path_buf(),
            diagnostics_enabled: false,
            last_write: None,
            high_allocations_warn,
            high_allocations_critical,
        })
    }

    pub fn set_allocation_thresholds(&mut self, warn: u64, critical: u64) {
        self.high_allocations_warn = warn;
        self.high_allocations_critical = if warn > 0 {
            critical.max(warn)
        } else {
            critical
        };
    }

    pub fn allocation_thresholds(&self) -> (u64, u64) {
        (self.high_allocations_warn, self.high_allocations_critical)
    }

    pub fn online_backup(&self, dest: &Path) -> Result<Value> {
        ensure!(
            !dest.as_os_str().is_empty(),
            "backup destination path must not be empty"
        );
        if let Some(parent) = dest.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let tmp_name = format!(
            ".{}.oxiscope-tmp-{}",
            dest.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("backup.sqlite"),
            Uuid::new_v4()
        );
        let tmp_path = dest.with_file_name(tmp_name);
        let _ = std::fs::remove_file(&tmp_path);
        let tmp_str = tmp_path
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("backup destination path must be valid UTF-8"))?;
        let res = (|| -> Result<Value> {
            self.conn.execute("VACUUM INTO ?1", params![tmp_str])?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))?;
            }
            {
                let verify_conn = Connection::open_with_flags(
                    &tmp_path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?;
                let check: String =
                    verify_conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
                ensure!(check == "ok", "backup integrity_check failed: {check}");
            }
            let bytes = std::fs::metadata(&tmp_path)?.len();
            std::fs::rename(&tmp_path, dest)?;
            Ok(json!({
                "status": "ok",
                "backup_path": dest.display().to_string(),
                "bytes": bytes,
                "schema_version": 9,
            }))
        })();
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        res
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
            let title_str = title(&event);
            let issue = fingerprint_for_project(1, &event);
            let trace_id = extract_event_trace_id(&event);
            let level = extract_event_level(&event);
            let platform = extract_event_platform(&event);
            let culprit = extract_event_culprit(&event);
            let _ = upsert_issue_row(
                &tx,
                UpsertIssueParams {
                    id: &issue,
                    project_id: 1,
                    category: "error",
                    title: &title_str,
                    level,
                    platform,
                    culprit,
                    delta_count: 1,
                    seen_at: now,
                    latest_event_id: &id,
                },
            )?;
            tx.execute(
                "INSERT INTO events (id, issue_id, received_at, payload, trace_id, project_id) VALUES (?1, ?2, ?3, ?4, ?5, 1)",
                params![id, issue, now, event.to_string(), trace_id],
            )?;
            result.accepted += 1;
        }
        tx.commit()?;
        Ok(result)
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn enqueue_batches(
        &mut self,
        batches: Vec<Vec<Value>>,
        max_pending_bytes: u64,
    ) -> Result<Vec<std::result::Result<IngestResult, QueueFull>>> {
        let tagged = batches.into_iter().map(|b| (1i64, b)).collect();
        self.enqueue_project_batches(tagged, max_pending_bytes)
    }

    /// Commit normalized envelopes with project attribution to the durable inbox before acknowledging receipt.
    pub fn enqueue_project_batches(
        &mut self,
        batches: Vec<(i64, Vec<Value>)>,
        max_pending_bytes: u64,
    ) -> Result<Vec<std::result::Result<IngestResult, QueueFull>>> {
        self.last_write = None;
        let start = self.diagnostics_enabled.then(Instant::now);
        let batches = batches
            .into_iter()
            .map(|(pid, events)| Ok((pid, normalize(events)?)))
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
        let mut exists = tx.prepare_cached(
            "SELECT 1 FROM events WHERE id=?1 UNION ALL SELECT 1 FROM inbox WHERE id=?1",
        )?;
        let mut insert = tx.prepare_cached(
            "INSERT INTO inbox (id, received_at, payload, bytes, project_id) VALUES (?1,?2,?3,?4,?5)",
        )?;
        for (project_id, batch) in batches {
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
                insert.execute(params![id, now, payload, payload.len() as i64, project_id])?;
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

    pub fn drain_pending(&mut self, limit: usize) -> Result<usize> {
        self.drain_pending_with_byte_limit(limit, MAX_INDEX_BATCH_BYTES)
    }

    pub fn drain_pending_with_byte_limit(
        &mut self,
        limit: usize,
        max_payload_bytes: usize,
    ) -> Result<usize> {
        let (count, _) = self.drain_pending_with_alerts(limit, max_payload_bytes)?;
        Ok(count)
    }

    pub fn drain_pending_with_alerts(
        &mut self,
        limit: usize,
        max_payload_bytes: usize,
    ) -> Result<(usize, Vec<IssueAlert>)> {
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
                "SELECT id,received_at,payload,bytes,project_id FROM inbox ORDER BY rowid LIMIT ?1",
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
                    row.get::<_, i64>(4)?,
                ));
                buffered_bytes = buffered_bytes.saturating_add(bytes);
            }
            receipts
        };
        let mut exists = tx.prepare_cached("SELECT 1 FROM events WHERE id=?1")?;
        let mut insert = tx.prepare_cached(
            "INSERT INTO events (id, issue_id, received_at, payload, trace_id, project_id) VALUES (?1,?2,?3,?4,?5,?6)",
        )?;
        let mut delete = tx.prepare_cached("DELETE FROM inbox WHERE id=?1")?;
        let mut alerts = Vec::new();
        for (id, received_at, payload, project_id) in &receipts {
            let event: Value = serde_json::from_str(payload)?;
            if exists.query_row([id], |_| Ok(())).optional()?.is_none() {
                let issue = fingerprint_for_project(*project_id, &event);
                let trace_id = extract_event_trace_id(&event);
                let title_str = title(&event);
                let level = extract_event_level(&event);
                let platform = extract_event_platform(&event);
                let culprit = extract_event_culprit(&event);
                if let Some(alert) = upsert_issue_row(
                    &tx,
                    UpsertIssueParams {
                        id: &issue,
                        project_id: *project_id,
                        category: "error",
                        title: &title_str,
                        level,
                        platform,
                        culprit,
                        delta_count: 1,
                        seen_at: *received_at,
                        latest_event_id: id,
                    },
                )? {
                    alerts.push(alert);
                }
                insert.execute(params![
                    id,
                    issue,
                    received_at,
                    payload,
                    trace_id,
                    project_id
                ])?;
            }
            delete.execute([id])?;
        }
        drop((exists, insert, delete));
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
        Ok((receipts.len(), alerts))
    }

    pub fn queue_stats(&self) -> Result<Value> {
        self.conn.query_row("SELECT events,bytes,(SELECT received_at FROM inbox ORDER BY rowid LIMIT 1),(SELECT COUNT(*) FROM events) FROM inbox_size WHERE singleton=1", [], |row| {
            Ok(json!({"pending_events":row.get::<_,i64>(0)?,"pending_bytes":row.get::<_,i64>(1)?,"oldest_received_at":row.get::<_,Option<i64>>(2)?,"indexed_events":row.get::<_,i64>(3)?}))
        }).map_err(Into::into)
    }

    pub fn issues(&self, limit: usize, offset: usize) -> Result<Value> {
        self.issues_filtered(&IssueListQuery {
            project_id: None,
            status: None,
            category: None,
            limit,
            offset,
        })
    }

    pub fn issues_filtered(&self, q: &IssueListQuery) -> Result<Value> {
        let limit = q.limit.clamp(1, 100);
        let mut stmt = self.conn.prepare(
            "SELECT id,title,count,first_seen,last_seen,latest_event_id,
                    project_id,category,status,level,platform,culprit,regression_count
             FROM issues
             WHERE (?1 IS NULL OR project_id = ?1)
               AND (?2 IS NULL OR status = ?2)
               AND (?3 IS NULL OR category = ?3)
             ORDER BY last_seen DESC, id DESC
             LIMIT ?4 OFFSET ?5",
        )?;
        let rows = stmt.query_map(
            params![
                q.project_id,
                q.status.as_deref(),
                q.category.as_deref(),
                (limit + 1) as i64,
                q.offset as i64
            ],
            issue_row,
        )?;
        let mut items = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        let next = if items.len() > limit {
            items.pop();
            Some(q.offset + limit)
        } else {
            None
        };
        Ok(json!({"items": items, "next_offset": next}))
    }

    pub fn issue(&self, id: &str) -> Result<Option<Value>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id,title,count,first_seen,last_seen,latest_event_id,
                        project_id,category,status,level,platform,culprit,regression_count
                 FROM issues WHERE id=?1",
                [id],
                issue_row,
            )
            .optional()?)
    }

    pub fn update_issue_status(&mut self, id: &str, status: &str) -> Result<Option<Value>> {
        ensure!(
            matches!(status, "unresolved" | "resolved" | "ignored"),
            "invalid issue status"
        );
        let updated = self.conn.execute(
            "UPDATE issues SET status = ?2 WHERE id = ?1",
            params![id, status],
        )?;
        if updated == 0 {
            return Ok(None);
        }
        self.issue(id)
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

    pub fn forward_outbox_counts(&self) -> Result<(u64, u64)> {
        let (ev, bytes): (i64, i64) = self.conn.query_row(
            "SELECT COALESCE(SUM(event_count), 0), COALESCE(SUM(bytes), 0) FROM forward_outbox",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok((ev.max(0) as u64, bytes.max(0) as u64))
    }

    pub fn forward_outbox_enqueue(
        &mut self,
        payload: &str,
        event_count: usize,
        now_ms: i64,
        max_bytes: u64,
    ) -> Result<(bool, u64, u64)> {
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let (cur_ev, cur_bytes): (i64, i64) = tx.query_row(
            "SELECT COALESCE(SUM(event_count), 0), COALESCE(SUM(bytes), 0) FROM forward_outbox",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let payload_bytes = payload.len() as u64;
        let cur_ev_u64 = cur_ev.max(0) as u64;
        let cur_bytes_u64 = cur_bytes.max(0) as u64;
        if cur_bytes_u64.saturating_add(payload_bytes) > max_bytes {
            return Ok((false, cur_ev_u64, cur_bytes_u64));
        }
        tx.execute(
            "INSERT INTO forward_outbox (payload, event_count, bytes, attempts, next_attempt_ms, created_at_ms)
             VALUES (?1, ?2, ?3, 0, ?4, ?4)",
            params![payload, event_count as i64, payload_bytes as i64, now_ms],
        )?;
        tx.commit()?;
        Ok((
            true,
            cur_ev_u64.saturating_add(event_count as u64),
            cur_bytes_u64.saturating_add(payload_bytes),
        ))
    }

    pub fn forward_outbox_due(&self, now_ms: i64, limit: usize) -> Result<Vec<ForwardOutboxRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, payload, event_count, attempts
             FROM forward_outbox
             WHERE next_attempt_ms <= ?1
             ORDER BY next_attempt_ms ASC, id ASC
             LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![now_ms, limit.clamp(1, 128) as i64], |r| {
                Ok(ForwardOutboxRow {
                    id: r.get(0)?,
                    payload: r.get(1)?,
                    event_count: r.get::<_, i64>(2)?.max(0) as u64,
                    attempts: r.get::<_, i64>(3)?.max(0) as u32,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn forward_outbox_complete(&mut self, ids: &[i64]) -> Result<(u64, u64)> {
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        {
            let mut del = tx.prepare_cached("DELETE FROM forward_outbox WHERE id = ?1")?;
            for id in ids {
                del.execute([id])?;
            }
        }
        let (ev, bytes): (i64, i64) = tx.query_row(
            "SELECT COALESCE(SUM(event_count), 0), COALESCE(SUM(bytes), 0) FROM forward_outbox",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        tx.commit()?;
        Ok((ev.max(0) as u64, bytes.max(0) as u64))
    }

    pub fn forward_outbox_reschedule_or_drop(
        &mut self,
        id: i64,
        next_attempts: u32,
        max_attempts: u32,
        next_attempt_ms: i64,
    ) -> Result<(bool, u64, u64)> {
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let dropped = if next_attempts >= max_attempts {
            tx.execute("DELETE FROM forward_outbox WHERE id = ?1", [id])?;
            true
        } else {
            tx.execute(
                "UPDATE forward_outbox SET attempts = ?2, next_attempt_ms = ?3 WHERE id = ?1",
                params![id, i64::from(next_attempts), next_attempt_ms],
            )?;
            false
        };
        let (ev, bytes): (i64, i64) = tx.query_row(
            "SELECT COALESCE(SUM(event_count), 0), COALESCE(SUM(bytes), 0) FROM forward_outbox",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        tx.commit()?;
        Ok((dropped, ev.max(0) as u64, bytes.max(0) as u64))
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

fn extract_event_trace_id(event: &Value) -> Option<String> {
    event
        .pointer("/contexts/trace/trace_id")
        .and_then(Value::as_str)
        .map(|s| {
            s.chars()
                .filter(|c| c.is_ascii_hexdigit())
                .collect::<String>()
                .to_ascii_lowercase()
        })
        .filter(|s| !s.is_empty())
}

fn extract_event_level(event: &Value) -> &str {
    event["level"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("error")
}

fn extract_event_platform(event: &Value) -> &str {
    event["platform"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
}

fn extract_event_culprit(event: &Value) -> Option<&str> {
    event["transaction"]
        .as_str()
        .or_else(|| event["culprit"].as_str())
        .filter(|s| !s.is_empty())
}

pub(crate) fn upsert_issue_row(
    tx: &rusqlite::Transaction<'_>,
    p: UpsertIssueParams<'_>,
) -> Result<Option<IssueAlert>> {
    let prev_status: Option<String> = tx
        .prepare_cached("SELECT status FROM issues WHERE id = ?1")?
        .query_row([p.id], |r| r.get(0))
        .optional()?;

    let alert_kind = match prev_status.as_deref() {
        None => {
            tx.prepare_cached(
                "INSERT INTO issues (
                    id, title, count, first_seen, last_seen, latest_event_id,
                    project_id, category, status, level, platform, culprit, regression_count
                 ) VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6, ?7, 'unresolved', ?8, ?9, ?10, 0)",
            )?
            .execute(params![
                p.id,
                p.title,
                p.delta_count,
                p.seen_at,
                p.latest_event_id,
                p.project_id,
                p.category,
                p.level,
                p.platform,
                p.culprit,
            ])?;
            Some("issue.created")
        }
        Some(prev) => {
            let regressed = prev == "resolved";
            let next_status = if regressed { "unresolved" } else { prev };
            let reg_delta = i64::from(regressed);
            tx.prepare_cached(
                "UPDATE issues SET
                    count = count + ?2,
                    first_seen = MIN(first_seen, ?3),
                    last_seen = MAX(last_seen, ?3),
                    latest_event_id = CASE
                        WHEN ?3 >= last_seen AND ?4 != '' THEN ?4
                        ELSE latest_event_id
                    END,
                    status = ?5,
                    regression_count = regression_count + ?6,
                    culprit = COALESCE(culprit, ?7)
                 WHERE id = ?1",
            )?
            .execute(params![
                p.id,
                p.delta_count,
                p.seen_at,
                p.latest_event_id,
                next_status,
                reg_delta,
                p.culprit,
            ])?;
            if regressed {
                Some("issue.regression")
            } else {
                None
            }
        }
    };

    let Some(kind) = alert_kind else {
        return Ok(None);
    };
    let issue = tx
        .prepare_cached(
            "SELECT id,title,count,first_seen,last_seen,latest_event_id,
                    project_id,category,status,level,platform,culprit,regression_count
             FROM issues WHERE id=?1",
        )?
        .query_row([p.id], issue_row)?;
    Ok(Some(IssueAlert { kind, issue }))
}

fn issue_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    Ok(json!({
        "id": r.get::<_, String>(0)?,
        "title": r.get::<_, String>(1)?,
        "count": r.get::<_, i64>(2)?,
        "first_seen": r.get::<_, i64>(3)?,
        "last_seen": r.get::<_, i64>(4)?,
        "latest_event_id": r.get::<_, String>(5)?,
        "project_id": r.get::<_, i64>(6)?,
        "category": r.get::<_, String>(7)?,
        "status": r.get::<_, String>(8)?,
        "level": r.get::<_, String>(9)?,
        "platform": r.get::<_, String>(10)?,
        "culprit": r.get::<_, Option<String>>(11)?,
        "regression_count": r.get::<_, i64>(12)?,
    }))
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

#[cfg(test)]
fn fingerprint(event: &Value) -> String {
    fingerprint_for_project(1, event)
}

fn fingerprint_for_project(project_id: i64, event: &Value) -> String {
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
    let key = if project_id <= 1 {
        json!(["grouping-v1", event["platform"], parts])
    } else {
        json!(["grouping-v1", project_id, event["platform"], parts])
    };
    blake3::hash(key.to_string().as_bytes())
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
            9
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

#[cfg(test)]
mod apm_tests {
    use super::*;
    use crate::apm::*;
    use oxi_ingest::apm::LatencyHistogram;

    #[test]
    fn projects_apm_rollups_queries_and_trace_error_linking() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path()).unwrap();

        let projects = store.projects().unwrap();
        assert_eq!(projects.len(), 1);
        assert_eq!(projects[0].id, 1);
        let p2 = store.create_project("rails-prod", "Rails Prod").unwrap();
        assert_eq!(p2.id, 2);
        assert!(store.create_project("INVALID SLUG", "Bad").is_err());

        let now_ms = 1_764_974_880_000_i64;
        let bucket_minute = now_ms.div_euclid(60_000);
        let trace_id = "81387d89ab124b88934123481237abcd";
        let tx_event_id = "a73646571773420fa4932148737b6781";

        store
            .ingest(vec![json!({
                "event_id": "b73646571773420fa4932148737b6782",
                "message": "Checkout failed",
                "contexts": {"trace": {"trace_id": trace_id}}
            })])
            .unwrap();

        let mut hist = LatencyHistogram::default();
        hist.record_us(120_000);
        hist.record_us(40_000);
        let raw_tx = json!({
            "event_id": tx_event_id,
            "transaction": "OrdersController#show",
            "start_timestamp": 1764974880.0,
            "timestamp": 1764974880.120,
            "contexts": {"trace": {"trace_id": trace_id, "span_id": "1111222233334444", "op": "http.server"}},
            "spans": [
                {
                    "span_id": "cccc000000000001",
                    "parent_span_id": "1111222233334444",
                    "op": "view.process_action.action_controller",
                    "description": "OrdersController#show",
                    "start_timestamp": 1764974880.005,
                    "timestamp": 1764974880.115
                },
                {
                    "span_id": "aaaa000000000001",
                    "parent_span_id": "cccc000000000001",
                    "op": "db.sql.active_record",
                    "description": "SELECT * FROM products WHERE id = 1",
                    "start_timestamp": 1764974880.010,
                    "timestamp": 1764974880.015,
                    "data": {"code.stacktrace": "app/services/catalog_pricing_service.rb:12 in line_item_payload\napp/controllers/orders_controller.rb:14 in show"}
                },
                {
                    "span_id": "aaaa000000000002",
                    "parent_span_id": "cccc000000000001",
                    "op": "db.sql.active_record",
                    "description": "SELECT * FROM products WHERE id = 2",
                    "start_timestamp": 1764974880.016,
                    "timestamp": 1764974880.021,
                    "data": {"code.stacktrace": "app/services/catalog_pricing_service.rb:12 in line_item_payload\napp/controllers/orders_controller.rb:14 in show"}
                }
            ]
        })
        .to_string();
        let payload_zstd = zstd::bulk::compress(raw_tx.as_bytes(), 1).unwrap();
        let prof_payload = json!({
            "profile_id": "p73646571773420fa4932148737b6789",
            "transaction_id": tx_event_id,
            "trace_id": trace_id,
            "transaction": "OrdersController#show",
            "platform": "ruby",
            "sample_count": 4,
            "duration_ms": 40.0,
            "in_app_sample_pct": 100.0,
            "top_function": "CatalogPricingService#line_item_payload",
            "top_functions": [
                {
                    "function": "CatalogPricingService#line_item_payload",
                    "filename": "app/services/catalog_pricing_service.rb",
                    "lineno": 12,
                    "in_app": true,
                    "self_samples": 3,
                    "total_samples": 4,
                    "self_pct": 75.0,
                    "total_pct": 100.0,
                    "self_ms": 30.0,
                    "total_ms": 40.0
                }
            ],
            "frames": [{"function": "CatalogPricingService#line_item_payload", "filename": "app/services/catalog_pricing_service.rb", "lineno": 12, "in_app": true}],
            "stacks": [[0]],
            "samples": [{"stack_id": 0, "elapsed_us": 10000, "thread_id": "0"}]
        })
        .to_string();
        let profile_zstd = zstd::bulk::compress(prof_payload.as_bytes(), 1).unwrap();

        let batch = ApmFlushBatch {
            rollups: vec![ApmRollupDelta {
                project_id: 2,
                environment: "production".into(),
                transaction_name: "OrdersController#show".into(),
                handler_name: Some("OrdersController#show".into()),
                route_name: Some("GET /orders/:id".into()),
                op: "http.server".into(),
                platform: "ruby".into(),
                bucket_minute,
                count: 2,
                error_count: 1,
                n_plus_one_count: 1,
                sum_duration_us: 160_000,
                sum_db_us: 80_000,
                sum_view_us: 30_000,
                sum_cache_us: 5_000,
                sum_http_us: 15_000,
                sum_app_us: 30_000,
                sum_allocations: 5000,
                approx_alloc_count: 0,
                sum_gc_us: 0,
                weighted_count: 2.0,
                weighted_error_count: 1.0,
                weighted_n_plus_one_count: 1.0,
                weighted_duration_us: 160_000.0,
                weighted_db_us: 80_000.0,
                weighted_view_us: 30_000.0,
                weighted_cache_us: 5_000.0,
                weighted_http_us: 15_000.0,
                weighted_app_us: 30_000.0,
                weighted_allocations: 5000.0,
                weighted_gc_us: 0.0,
                histogram: hist,
            }],
            sql_rollups: vec![ApmSqlRollupDelta {
                project_id: 2,
                environment: "production".into(),
                transaction_name: "OrdersController#show".into(),
                sql_fingerprint: "deadbeef12345678".into(),
                bucket_minute,
                sample_sql: "SELECT * FROM products WHERE id = ?".into(),
                source_location: Some("app/controllers/orders_controller.rb:14".into()),
                call_stack_json: Some(
                    json!([
                        "app/services/catalog_pricing_service.rb:12 in line_item_payload",
                        "app/controllers/orders_controller.rb:14 in show"
                    ])
                    .to_string(),
                ),
                exec_count: 15,
                tx_count: 2,
                n_plus_one_tx_count: 1,
                sum_duration_us: 75_000,
                weighted_exec_count: 15.0,
                weighted_tx_count: 2.0,
                weighted_n_plus_one_tx_count: 1.0,
                weighted_duration_us: 75_000.0,
            }],
            traces: vec![ApmTraceRecord {
                event_id: tx_event_id.into(),
                project_id: 2,
                trace_id: Some(trace_id.into()),
                transaction_name: "OrdersController#show".into(),
                handler_name: Some("OrdersController#show".into()),
                route_name: Some("GET /orders/:id".into()),
                segment: "error".into(),
                environment: "production".into(),
                release_name: Some("shop@1.0".into()),
                platform: "ruby".into(),
                op: "http.server".into(),
                status: "internal_error".into(),
                timestamp_ms: now_ms,
                duration_us: 120_000,
                db_us: 60_000,
                view_us: 20_000,
                cache_us: 2_000,
                http_us: 10_000,
                app_us: 28_000,
                span_count: 16,
                allocations: 0,
                allocations_approximate: false,
                gc_us: 0,
                has_n_plus_one: true,
                sample_reason: "error".into(),
                sample_weight: 1.0,
                payload_zstd,
            }],
            profiles: vec![ApmProfileRecord {
                profile_id: "p73646571773420fa4932148737b6789".into(),
                project_id: 2,
                transaction_id: Some(tx_event_id.into()),
                trace_id: Some(trace_id.into()),
                transaction_name: "OrdersController#show".into(),
                environment: "production".into(),
                release_name: Some("shop@1.0".into()),
                platform: "ruby".into(),
                timestamp_ms: now_ms,
                duration_us: 40_000,
                sample_count: 4,
                top_function: Some("CatalogPricingService#line_item_payload".into()),
                payload_zstd: profile_zstd,
            }],
            client_reports: vec![ClientReportDelta {
                project_id: 2,
                bucket_minute,
                reason: "sample_rate".into(),
                category: "transaction".into(),
                quantity: 4,
            }],
            sessions: vec![SessionRollupDelta {
                project_id: 2,
                environment: "production".into(),
                release_name: "shop@1.0".into(),
                bucket_minute,
                total_sessions: 20,
                errored_sessions: 1,
                crashed_sessions: 1,
                abnormal_sessions: 0,
            }],
            check_ins: vec![CheckInRecord {
                check_in_id: "c73646571773420fa4932148737b6783".into(),
                project_id: 2,
                monitor_slug: "nightly-sync".into(),
                environment: "production".into(),
                release_name: Some("shop@1.0".into()),
                status: "ok".into(),
                duration_ms: Some(412.5),
                timestamp_ms: now_ms,
                schedule_type: Some("crontab".into()),
                schedule_value: Some("0 2 * * *".into()),
            }],
            ..Default::default()
        };
        let stats = store.flush_apm_batch(&batch).unwrap();
        assert_eq!(stats.rollups_written, 1);
        assert_eq!(stats.profiles_written, 1);
        assert_eq!(stats.sessions_written, 1);
        assert_eq!(stats.check_ins_written, 1);
        assert_eq!(stats.alerts.len(), 1);
        assert_eq!(stats.alerts[0].kind, "issue.created");
        assert_eq!(stats.alerts[0].issue["category"], "performance");

        let perf_id = stats.alerts[0].issue["id"].as_str().unwrap().to_owned();
        let resolved = store
            .update_issue_status(&perf_id, "resolved")
            .unwrap()
            .unwrap();
        assert_eq!(resolved["status"], "resolved");

        // Flushing again merges counts AND triggers regression on the resolved N+1 performance issue!
        let stats2 = store.flush_apm_batch(&batch).unwrap();
        assert_eq!(stats2.alerts.len(), 1);
        assert_eq!(stats2.alerts[0].kind, "issue.regression");
        assert_eq!(stats2.alerts[0].issue["status"], "unresolved");
        assert_eq!(stats2.alerts[0].issue["regression_count"], 1);

        let perf_issues = store
            .issues_filtered(&IssueListQuery {
                project_id: Some(2),
                status: Some("unresolved".into()),
                category: Some("performance".into()),
                limit: 20,
                offset: 0,
            })
            .unwrap();
        assert_eq!(perf_issues["items"].as_array().unwrap().len(), 1);

        let endpoints = store
            .apm_endpoints(&EndpointListQuery {
                project_id: 2,
                environment: Some("production".into()),
                op_class: "web".into(),
                since_ms: now_ms - 60_000,
                until_ms: now_ms + 60_000,
                sort: "impact".into(),
                limit: 20,
            })
            .unwrap();
        assert_eq!(endpoints["total_count"], 4);
        assert_eq!(
            endpoints["items"][0]["transaction"],
            "OrdersController#show"
        );
        assert_eq!(endpoints["items"][0]["platform"], "ruby");
        assert!(
            endpoints["items"][0]["breakdown_ms"]["app"]
                .as_f64()
                .unwrap()
                > 0.0
        );

        let detail = store
            .apm_endpoint_detail(&EndpointDetailQuery {
                project_id: 2,
                environment: Some("production".into()),
                transaction_name: "OrdersController#show".into(),
                since_ms: now_ms - 60_000,
                until_ms: now_ms + 60_000,
            })
            .unwrap()
            .unwrap();
        assert_eq!(detail["count"], 4);
        assert_eq!(detail["sql_queries"][0]["is_n_plus_one"], true);
        assert_eq!(
            detail["sql_queries"][0]["call_stack"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(detail["traces"].as_array().unwrap().len(), 1);
        assert_eq!(detail["traces"][0]["has_profile"], true);
        assert_eq!(
            detail["top_functions"][0]["function"],
            "CatalogPricingService#line_item_payload"
        );

        let n1 = store
            .apm_n_plus_one(2, None, now_ms - 60_000, now_ms + 60_000, 10)
            .unwrap();
        assert_eq!(n1["items"][0]["n_plus_one_tx_count"], 2);
        assert_eq!(n1["items"][0]["call_stack"].as_array().unwrap().len(), 2);

        let trace = store.apm_trace(trace_id).unwrap().unwrap();
        assert_eq!(trace["event_id"], tx_event_id);
        assert_eq!(trace["linked_errors"].as_array().unwrap().len(), 1);
        assert_eq!(trace["linked_errors"][0]["title"], "Checkout failed");
        assert!(trace["event_sequence"].as_array().unwrap().len() >= 2);
        assert_eq!(trace["event_sequence"][1]["count"], 2);
        assert_eq!(
            trace["profile"]["top_function"],
            "CatalogPricingService#line_item_payload"
        );

        let rel = store
            .release_health(2, Some("production"), now_ms - 60_000, now_ms + 60_000, 10)
            .unwrap();
        assert_eq!(rel["items"][0]["release"], "shop@1.0");
        assert_eq!(rel["items"][0]["total_sessions"], 40);

        let mons = store.cron_monitors(2, Some("production"), 10).unwrap();
        assert_eq!(mons["items"][0]["monitor_slug"], "nightly-sync");
        assert_eq!(mons["items"][0]["ok_count"], 2);

        let log_batch = vec![
            oxi_ingest::logs::build_extracted_log(oxi_ingest::logs::RawLogInput {
                timestamp_ms: now_ms,
                level: Some("error"),
                severity_number: Some(17),
                service_name: "rails-shop".into(),
                environment: "production".into(),
                release_name: Some("shop@1.0".into()),
                trace_id: Some(trace_id.into()),
                span_id: None,
                body: "DB lock timeout on order 1001".into(),
                attributes: json!({"order_id": 1001}),
            }),
            oxi_ingest::logs::build_extracted_log(oxi_ingest::logs::RawLogInput {
                timestamp_ms: now_ms + 50,
                level: Some("error"),
                severity_number: Some(17),
                service_name: "rails-shop".into(),
                environment: "production".into(),
                release_name: Some("shop@1.0".into()),
                trace_id: Some(trace_id.into()),
                span_id: None,
                body: "DB lock timeout on order 2002".into(),
                attributes: json!({"order_id": 2002}),
            }),
            oxi_ingest::logs::build_extracted_log(oxi_ingest::logs::RawLogInput {
                timestamp_ms: now_ms - 120_000,
                level: Some("warn"),
                severity_number: Some(13),
                service_name: "rails-shop".into(),
                environment: "production".into(),
                release_name: Some("shop@1.0".into()),
                trace_id: None,
                span_id: None,
                body: "Slow cache lookup 45ms".into(),
                attributes: json!({}),
            }),
        ];
        let ing_logs = store.ingest_logs(2, &log_batch).unwrap();
        assert_eq!(ing_logs["accepted"], 3);
        assert_eq!(ing_logs["patterns"], 2);

        let queried = store
            .query_logs(&logs::LogListQuery {
                project_id: 2,
                environment: Some("production".into()),
                service_name: Some("rails-shop".into()),
                level: Some("error+".into()),
                trace_id: Some(trace_id.into()),
                span_id: None,
                pattern_fingerprint: None,
                search: Some("lock timeout".into()),
                since_ms: now_ms - 60_000,
                until_ms: now_ms + 60_000,
                limit: 10,
                offset: 0,
            })
            .unwrap();
        assert_eq!(queried["items"].as_array().unwrap().len(), 2);

        let patterns = store
            .log_patterns(&logs::LogPatternQuery {
                project_id: 2,
                environment: None,
                service_name: None,
                level: Some("warn+".into()),
                since_ms: now_ms - 60_000,
                until_ms: now_ms + 60_000,
                limit: 10,
            })
            .unwrap();
        assert_eq!(patterns["items"].as_array().unwrap().len(), 1);
        assert_eq!(patterns["items"][0]["count"], 2);
        assert_eq!(patterns["items"][0]["is_new"], true);

        let stats = store
            .log_stats(&logs::LogStatsQuery {
                project_id: 2,
                environment: None,
                service_name: None,
                since_ms: now_ms - 60_000,
                until_ms: now_ms + 60_000,
            })
            .unwrap();
        assert_eq!(stats["error_logs"], 2);

        let trace_with_logs = store.apm_trace(trace_id).unwrap().unwrap();
        assert_eq!(
            trace_with_logs["correlated_logs"].as_array().unwrap().len(),
            2
        );

        let err_issues = store
            .issues_filtered(&IssueListQuery {
                project_id: Some(1),
                status: None,
                category: Some("error".into()),
                limit: 10,
                offset: 0,
            })
            .unwrap();
        let err_issue_id = err_issues["items"][0]["id"].as_str().unwrap();
        let ctx = store.issue_context(err_issue_id).unwrap().unwrap();
        assert_eq!(ctx["correlated_logs"].as_array().unwrap().len(), 2);
        assert_eq!(ctx["linked_trace"]["transaction"], "OrdersController#show");

        let diag = store
            .diagnose(&logs::DiagnoseQuery {
                project_id: 2,
                environment: Some("production".into()),
                since_ms: now_ms - 180_000,
                until_ms: now_ms + 60_000,
            })
            .unwrap();
        assert_ne!(diag["health_status"], "healthy");
        assert!(!diag["findings"].as_array().unwrap().is_empty());

        // Test online backup snapshot and configurable allocation thresholds
        let backup_file = dir.path().join("backups/snap.sqlite");
        let backup_res = store.online_backup(&backup_file).unwrap();
        assert_eq!(backup_res["status"], "ok");
        assert!(backup_res["bytes"].as_u64().unwrap() > 0);
        let snap_dir = tempfile::tempdir().unwrap();
        std::fs::copy(&backup_file, snap_dir.path().join("oxiscope.sqlite")).unwrap();
        let mut snap_store = Store::open(snap_dir.path()).unwrap();
        assert_eq!(snap_store.projects().unwrap().len(), 2);
        snap_store.set_allocation_thresholds(100_000, 250_000);
        assert_eq!(snap_store.allocation_thresholds(), (100_000, 250_000));
        snap_store.set_allocation_thresholds(0, 0);
        assert_eq!(snap_store.allocation_thresholds(), (0, 0));

        let pruned = store.prune_apm(now_ms + 1, bucket_minute + 1, 100).unwrap();
        assert_eq!(pruned["deleted_traces"], 1);
        assert_eq!(pruned["deleted_rollups"], 1);
        assert_eq!(pruned["deleted_sql_rollups"], 1);
        assert_eq!(pruned["deleted_sessions"], 1);
        assert_eq!(pruned["deleted_logs"], 2);
        assert!(pruned["deleted_log_rollups"].as_i64().unwrap() >= 1);
    }
}
