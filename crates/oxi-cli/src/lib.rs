//! Agent-native dual-mode CLI shared between `oxi` and `oxiscope`.

pub mod client;
pub mod format;
pub mod profile;

use crate::{
    client::{Backend, CliError, build_http_client, format_dsn, resolve_backend},
    format::{OutputFormat, RenderView, render_output},
    profile::{
        Profile, load_profiles, normalize_server_url, profiles_path, redact_token, save_profiles,
        validate_profile_name,
    },
};
use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand};
use oxi_catalog::{
    IssueListQuery,
    apm::{
        AggregateTraceOptions, EndpointDetailQuery, EndpointListQuery, TraceNodeDetailQuery,
        validate_latency_range_param,
    },
    logs::{DiagnoseQuery, LogListQuery, LogPatternQuery, LogStatsQuery},
};
use oxi_ingest::logs::{CliLogDefaults, ExtractedLog, parse_cli_log_line};
use serde_json::{Value, json};
use std::{
    collections::{HashSet, VecDeque},
    io::{BufRead, Read, Write},
    net::{IpAddr, SocketAddr, TcpStream},
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Debug, Args)]
pub struct GlobalArgs {
    /// Local storage directory (`oxiscope-data` by default when no remote profile/URL is selected).
    #[arg(long, global = true, env = "OXISCOPE_DATA_DIR")]
    pub data_dir: Option<PathBuf>,
    #[arg(
        long,
        global = true,
        env = "OXISCOPE_HOST",
        default_value = "127.0.0.1"
    )]
    pub host: IpAddr,
    #[arg(long, global = true, env = "PORT", default_value = "8080")]
    pub port: u16,
    #[arg(long, global = true, env = "OXISCOPE_BASE_URL")]
    pub base_url: Option<String>,
    /// Remote Oxiscope HTTP base URL (e.g. https://oxiscope.example.com).
    #[arg(long, global = true, env = "OXISCOPE_URL")]
    pub url: Option<String>,
    /// Bearer API read token for remote Oxiscope HTTP mode.
    #[arg(long, global = true, env = "OXISCOPE_API_TOKEN")]
    pub token: Option<String>,
    /// Named remote connection profile from `profiles.json`.
    #[arg(long, global = true, env = "OXISCOPE_PROFILE")]
    pub profile: Option<String>,
    /// Custom PEM root CA bundle for TLS verification against private/self-signed HTTPS endpoints.
    #[arg(long, global = true, env = "OXISCOPE_CA_CERT")]
    pub ca_cert: Option<PathBuf>,
    /// Output format (`json`, `jsonl`, or token-compact `md`).
    #[arg(long, global = true, value_enum, default_value_t = OutputFormat::Json)]
    pub format: OutputFormat,
    /// Truncate stdout cleanly to at most N bytes (preserving valid JSON).
    #[arg(long, global = true)]
    pub max_bytes: Option<usize>,
    /// Disable truncation for full output.
    #[arg(long, global = true, default_value_t = false)]
    pub full: bool,
}

impl GlobalArgs {
    pub fn backend(&self) -> Result<Backend> {
        resolve_backend(
            self.data_dir.as_deref(),
            self.url.as_deref(),
            self.token.as_deref(),
            self.profile.as_deref(),
            self.ca_cert.as_deref(),
        )
    }

    pub fn require_local_dir_for_serve(&self) -> PathBuf {
        self.data_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from("oxiscope-data"))
    }
}

#[derive(Debug, Subcommand)]
pub enum SharedCommand {
    /// Machine-readable command, flag, schema, and workflow guide for AI agents.
    Schema,
    /// Manage remote Oxiscope authentication profiles (`login`, `status`, `list`, `use`, `logout`).
    Auth {
        #[command(subcommand)]
        action: AuthAction,
    },
    /// One-shot cross-signal root-cause diagnosis across errors, APM, N+1 SQL, logs, releases, and monitors.
    Diagnose {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value = "1h")]
        window: String,
    },
    /// Show server capabilities, connection mode, queue counts, and projects.
    Status,
    /// Structured application logs: `query` (default), `patterns`, `stats`, `tail`, `send`.
    Logs(Box<LogsCmd>),
    /// Initialize storage and print DSN + private API token as JSON (local mode only). Keep output private.
    Config,
    /// List configured projects as JSON.
    Projects,
    /// Create a new project and print its DSN as JSON.
    ProjectCreate {
        slug: String,
        #[arg(long, default_value = "")]
        name: String,
        #[arg(long)]
        endpoint_naming: Option<String>,
    },
    /// Update an existing project's display name or endpoint naming mode (`handler` | `route`).
    ProjectUpdate {
        id: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        endpoint_naming: Option<String>,
    },
    /// Query APM endpoints ranked by Impact / User Misery.
    Endpoints {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value = "all")]
        op_class: String,
        #[arg(long, default_value = "1h")]
        window: String,
        #[arg(long, default_value = "impact")]
        sort: String,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
    },
    /// Inspect a single APM endpoint's latency histogram, segments, aggregate trace tree, SQL breakdown, and exemplar traces.
    Endpoint {
        transaction: String,
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        segment: Option<String>,
        #[arg(long, default_value = "full")]
        latency_range: String,
        #[arg(long)]
        node_id: Option<usize>,
        #[arg(long, default_value_t = 2)]
        depth: usize,
        #[arg(long, default_value = "1h")]
        window: String,
    },
    /// Inspect one [#node_id] inside an endpoint's aggregate trace tree (full SQL, occurrence %, and multi-frame call stack).
    TraceNode {
        transaction: String,
        node_id: usize,
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        segment: Option<String>,
        #[arg(long, default_value = "full")]
        latency_range: String,
        #[arg(long, default_value = "1h")]
        window: String,
    },
    /// List top N+1 SQL offenders across endpoints.
    NPlusOne {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value = "1h")]
        window: String,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
    },
    /// Inspect an APM trace by event_id or trace_id, including spans, linked errors, and correlated logs.
    Trace { id: String },
    /// List Release Health session metrics and crash-free rates.
    Releases {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value = "24h")]
        window: String,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
    },
    /// List deploys (auto-tracked from releases and explicitly recorded markers) with crash-free & request counts.
    Deploys {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value = "7d")]
        window: String,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
    },
    /// Record an explicit deploy marker for timeline alignment and regression detection.
    DeployCreate {
        release: String,
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long, default_value = "production")]
        env: String,
        #[arg(long)]
        sha: Option<String>,
        #[arg(long)]
        description: Option<String>,
    },
    /// Analyze latency trends, deploy before/after regressions, traffic surges, and allocation spikes.
    Trends {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        transaction: Option<String>,
        #[arg(long)]
        segment: Option<String>,
        #[arg(long, default_value = "6h")]
        window: String,
        #[arg(long)]
        bucket_minutes: Option<i64>,
    },
    /// List Cron Monitor check-in statuses.
    Monitors {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
    },
    /// Force remote server to flush in-memory APM/log rollups to SQLite.
    Flush,
    /// Query recent issues (error and performance).
    Issues {
        #[arg(long)]
        project: Option<i64>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        category: Option<String>,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
        #[arg(long, default_value = "0", value_parser = parse_offset)]
        offset: usize,
    },
    /// Issue workflow actions (`list`, `get`, `context`, `resolve`, `ignore`, `reopen`).
    Issue {
        #[command(subcommand)]
        action: IssueAction,
    },
    /// Read a full error event by ID.
    Event { id: String },
    /// Create a verified online SQLite snapshot backup (`VACUUM INTO` + `PRAGMA integrity_check`, local mode only).
    Backup { output: PathBuf },
    /// Inspect durable pending and indexed event counts.
    Queue,
    /// Read-only MCP over stdio (`modelcontextprotocol/rust-sdk`; supports local SQLite or remote HTTP).
    Mcp {
        /// Enable triage write tools such as `update_issue_status` (read-only by default).
        #[arg(long, env = "OXISCOPE_MCP_ALLOW_WRITES", default_value_t = false)]
        allow_writes: bool,
    },
    /// Check HTTP readiness without external curl/wget.
    Healthcheck,
}

#[derive(Debug, Subcommand)]
pub enum AuthAction {
    /// Store or update a named remote server profile in `profiles.json`.
    Login {
        #[arg(long)]
        url: String,
        #[arg(long)]
        token: String,
        #[arg(long, default_value = "default")]
        name: String,
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        ca_cert: Option<PathBuf>,
    },
    /// Show the resolved connection target (local vs remote profile) and active config path.
    Status,
    /// List saved remote profiles (with redacted tokens).
    List,
    /// Switch active remote profile.
    Use { name: String },
    /// Remove a saved profile (or all if `--all`).
    Logout {
        name: Option<String>,
        #[arg(long, default_value_t = false)]
        all: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum IssueAction {
    /// List issues with filters.
    List {
        #[arg(long)]
        project: Option<i64>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        category: Option<String>,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
        #[arg(long, default_value = "0", value_parser = parse_offset)]
        offset: usize,
    },
    /// Fetch issue metadata by ID.
    Get { id: String },
    /// Fetch rich triage bundle: issue, event/trace, top in_app_frames, linked trace, correlated logs, and next_commands.
    Context { id: String },
    /// Mark issue as `resolved`.
    Resolve { id: String },
    /// Mark issue as `ignored`.
    Ignore { id: String },
    /// Reopen issue as `unresolved`.
    Reopen { id: String },
}

#[derive(Debug, Args)]
pub struct LogsCmd {
    #[command(subcommand)]
    pub action: Option<LogsAction>,
    #[command(flatten)]
    pub filter: LogsQueryArgs,
}

#[derive(Clone, Debug, Args)]
pub struct LogsQueryArgs {
    #[arg(long, default_value_t = 1)]
    pub project: i64,
    #[arg(long)]
    pub env: Option<String>,
    #[arg(long)]
    pub service: Option<String>,
    /// Exact level (`trace|debug|info|warn|error|fatal`) or minimum threshold (`warn+|error+`).
    #[arg(long)]
    pub level: Option<String>,
    #[arg(long)]
    pub trace_id: Option<String>,
    #[arg(long)]
    pub span_id: Option<String>,
    #[arg(long)]
    pub pattern: Option<String>,
    #[arg(long)]
    pub search: Option<String>,
    #[arg(long, default_value = "1h")]
    pub window: String,
    #[arg(long, default_value = "50", value_parser = parse_log_limit)]
    pub limit: usize,
    #[arg(long, default_value = "0", value_parser = parse_offset)]
    pub offset: usize,
}

#[derive(Debug, Subcommand)]
pub enum LogsAction {
    /// Search structured logs with rich filters (default when no subcommand is given).
    Query(LogsQueryArgs),
    /// Cluster log templates by severity/count with spike delta vs previous window.
    Patterns {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        level: Option<String>,
        #[arg(long, default_value = "1h")]
        window: String,
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
    },
    /// Aggregate log volume, error rate, level distribution, and per-minute timeseries.
    Stats {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        service: Option<String>,
        #[arg(long, default_value = "1h")]
        window: String,
    },
    /// Poll recent logs (bounded with `--duration-secs` for agent safety).
    Tail {
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long)]
        env: Option<String>,
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        level: Option<String>,
        #[arg(long)]
        trace_id: Option<String>,
        #[arg(long)]
        search: Option<String>,
        #[arg(long, default_value_t = 1000)]
        interval_ms: u64,
        /// Stop after N seconds (`0` polls indefinitely until Ctrl+C).
        #[arg(long, default_value_t = 0)]
        duration_secs: u64,
        #[arg(long, default_value = "50", value_parser = parse_log_limit)]
        limit: usize,
    },
    /// Ingest log lines (inline message or `--stdin` NDJSON/plaintext) for storage and correlation.
    Send {
        /// Optional single log message (or pass `--stdin`).
        message: Option<String>,
        #[arg(long, default_value_t = false)]
        stdin: bool,
        #[arg(long, default_value_t = 1)]
        project: i64,
        #[arg(long, default_value = "app")]
        service: String,
        #[arg(long, default_value = "production")]
        env: String,
        #[arg(long)]
        release: Option<String>,
        #[arg(long, default_value = "info")]
        level: String,
        #[arg(long)]
        trace_id: Option<String>,
    },
}

#[derive(Parser)]
#[command(
    name = "oxi",
    version,
    about = "Agent-native CLI for Oxiscope (local SQLite or remote HTTP). Run `oxi schema` for machine-readable discovery."
)]
pub struct OxiCliArgs {
    #[command(flatten)]
    pub global: GlobalArgs,
    #[command(subcommand)]
    pub command: SharedCommand,
}

pub fn parse_limit(input: &str) -> std::result::Result<usize, String> {
    let value = input.parse::<usize>().map_err(|e| e.to_string())?;
    if (1..=100).contains(&value) {
        Ok(value)
    } else {
        Err("limit must be between 1 and 100".into())
    }
}

pub fn parse_log_limit(input: &str) -> std::result::Result<usize, String> {
    let value = input.parse::<usize>().map_err(|e| e.to_string())?;
    if (1..=200).contains(&value) {
        Ok(value)
    } else {
        Err("limit must be between 1 and 200".into())
    }
}

pub fn parse_offset(input: &str) -> std::result::Result<usize, String> {
    let value = input.parse::<usize>().map_err(|e| e.to_string())?;
    if value <= 1_000_000 {
        Ok(value)
    } else {
        Err("offset must be at most 1000000".into())
    }
}

pub fn print_error(code: &str, message: &str) {
    eprintln!(
        "{}",
        json!({"schema_version":1,"error":{"code":code,"message":message}})
    );
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Parse duration window (`30s`, `15m`, `1h`, `24h`, `7d`, `2w`) or `<since>..<until>` (RFC3339 or epoch ms).
pub fn parse_window(spec: &str, now: i64) -> Result<(i64, i64)> {
    let trimmed = spec.trim();
    if let Some((a, b)) = trimmed.split_once("..") {
        let since = parse_point_ms(a.trim())?;
        let until = if b.trim().is_empty() || b.trim().eq_ignore_ascii_case("now") {
            now
        } else {
            parse_point_ms(b.trim())?
        };
        if since > until {
            return Err(
                CliError::new("invalid_window", "window start must be <= window end").into(),
            );
        }
        return Ok((since, until));
    }
    if trimmed.len() >= 2 {
        let (num_part, unit) = trimmed.split_at(trimmed.len() - 1);
        if let Ok(val) = num_part.parse::<i64>()
            && val > 0
        {
            let mult = match unit {
                "s" => 1_000,
                "m" => 60_000,
                "h" => 3_600_000,
                "d" => 86_400_000,
                "w" => 604_800_000,
                _ => -1,
            };
            if mult > 0 {
                return Ok((now.saturating_sub(val.saturating_mul(mult)), now));
            }
        }
    }
    Err(CliError::new(
        "invalid_window",
        format!(
            "unsupported time window '{spec}' (expected e.g. 15m, 1h, 24h, 7d, or <since>..<until>)"
        ),
    )
    .into())
}

fn parse_point_ms(raw: &str) -> Result<i64> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(dt.timestamp_millis());
    }
    if let Ok(ms) = raw.parse::<i64>() {
        return Ok(ms);
    }
    Err(CliError::new("invalid_window", format!("invalid timestamp '{raw}'")).into())
}

pub fn exit_for_result(res: Result<()>) -> std::process::ExitCode {
    match res {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            let code = error
                .downcast_ref::<CliError>()
                .map_or("operation_failed", |error| error.code);
            print_error(code, &format!("{error:#}"));
            std::process::ExitCode::FAILURE
        }
    }
}

pub async fn run_shared(global: GlobalArgs, command: SharedCommand) -> Result<()> {
    match command {
        SharedCommand::Schema => {
            let doc = schema_document();
            let rendered = render_output(
                &doc,
                RenderView::Pretty,
                global.format,
                global.max_bytes,
                global.full,
            )?;
            println!("{rendered}");
            Ok(())
        }
        SharedCommand::Healthcheck => {
            run_healthcheck(&global).await?;
            Ok(())
        }
        SharedCommand::Auth { action } => run_auth(&global, action).await,
        SharedCommand::Config => {
            let backend = global.backend()?;
            let store = backend.open_local_store(false)?;
            let keys = store.credentials()?;
            let dsn = format_dsn(global.base_url.as_deref(), global.port, &keys.ingest_key, 1)?;
            let default_url = format!(
                "http://{}",
                SocketAddr::new("127.0.0.1".parse()?, global.port)
            );
            let base = global.base_url.as_deref().unwrap_or(&default_url);
            let val = json!({
                "dsn": dsn,
                "api_token": keys.api_token,
                "project_id": 1,
                "base_url": base,
                "data_dir": match &backend {
                    Backend::Local { data_dir } => data_dir.clone(),
                    Backend::Remote { .. } => unreachable!(),
                }
            });
            print_rendered(&val, RenderView::Pretty, &global)
        }
        SharedCommand::Backup { output } => {
            let backend = global.backend()?;
            let store = backend.open_local_store(false)?;
            let val = store.online_backup(&output)?;
            print_rendered(&val, RenderView::Pretty, &global)
        }
        SharedCommand::Mcp { allow_writes } => {
            let backend = global.backend()?;
            match backend {
                Backend::Local { .. } => {
                    let store = backend.open_local_store(true)?;
                    oxi_mcp::serve_stdio(oxi_mcp::StoreMcpBackend::new(store), allow_writes).await
                }
                remote @ Backend::Remote { .. } => oxi_mcp::serve_stdio(remote, allow_writes).await,
            }
        }
        SharedCommand::Status => {
            let val = global.backend()?.status().await?;
            print_rendered(&val, RenderView::Pretty, &global)
        }
        SharedCommand::Projects => {
            let val = global.backend()?.projects().await?;
            print_rendered(&val, RenderView::Pretty, &global)
        }
        SharedCommand::ProjectCreate {
            slug,
            name,
            endpoint_naming,
        } => {
            let val = global
                .backend()?
                .create_project(
                    &slug,
                    &name,
                    endpoint_naming.as_deref(),
                    global.base_url.as_deref(),
                    global.port,
                )
                .await?;
            print_rendered(&val, RenderView::Pretty, &global)
        }
        SharedCommand::ProjectUpdate {
            id,
            name,
            endpoint_naming,
        } => {
            let val = global
                .backend()?
                .update_project(&id, name.as_deref(), endpoint_naming.as_deref())
                .await?;
            print_rendered(&val, RenderView::Pretty, &global)
        }
        SharedCommand::Queue => {
            let val = global.backend()?.queue().await?;
            print_rendered(&val, RenderView::Queue, &global)
        }
        SharedCommand::Diagnose {
            project,
            env,
            window,
        } => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .diagnose(&DiagnoseQuery {
                    project_id: project,
                    environment: env,
                    since_ms,
                    until_ms,
                })
                .await?;
            print_rendered(&val, RenderView::Diagnose, &global)
        }
        SharedCommand::Endpoints {
            project,
            env,
            op_class,
            window,
            sort,
            limit,
        } => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .endpoints(&EndpointListQuery {
                    project_id: project,
                    environment: env,
                    op_class,
                    since_ms,
                    until_ms,
                    sort,
                    limit,
                })
                .await?;
            print_rendered(&val, RenderView::Endpoints, &global)
        }
        SharedCommand::Endpoint {
            transaction,
            project,
            env,
            segment,
            latency_range,
            node_id,
            depth,
            window,
        } => {
            let range = validate_latency_range_param(&latency_range)
                .map_err(|e| CliError::new("invalid_arguments", format!("{e}")))?;
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .endpoint_detail_with_options(
                    &EndpointDetailQuery {
                        project_id: project,
                        environment: env,
                        transaction_name: transaction,
                        since_ms,
                        until_ms,
                    },
                    segment.as_deref(),
                    &AggregateTraceOptions {
                        latency_range: range.to_owned(),
                        node_id,
                        depth: depth.clamp(1, 6),
                    },
                )
                .await?;
            print_rendered(&val, RenderView::EndpointDetail, &global)
        }
        SharedCommand::TraceNode {
            transaction,
            node_id,
            project,
            env,
            segment,
            latency_range,
            window,
        } => {
            let range = validate_latency_range_param(&latency_range)
                .map_err(|e| CliError::new("invalid_arguments", format!("{e}")))?;
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .endpoint_trace_node(&TraceNodeDetailQuery {
                    project_id: project,
                    environment: env,
                    transaction_name: transaction,
                    segment,
                    latency_range: range.to_owned(),
                    node_id,
                    since_ms,
                    until_ms,
                })
                .await?;
            print_rendered(&val, RenderView::TraceNode, &global)
        }
        SharedCommand::NPlusOne {
            project,
            env,
            window,
            limit,
        } => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .n_plus_one(project, env.as_deref(), since_ms, until_ms, limit)
                .await?;
            print_rendered(&val, RenderView::NPlusOne, &global)
        }
        SharedCommand::Trace { id } => {
            let val = global.backend()?.trace(&id).await?;
            print_rendered(&val, RenderView::Trace, &global)
        }
        SharedCommand::Releases {
            project,
            env,
            window,
            limit,
        } => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .releases(project, env.as_deref(), since_ms, until_ms, limit)
                .await?;
            print_rendered(&val, RenderView::Releases, &global)
        }
        SharedCommand::Deploys {
            project,
            env,
            window,
            limit,
        } => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .deploys(&oxi_catalog::apm::DeployListQuery {
                    project_id: project,
                    environment: env,
                    since_ms,
                    until_ms,
                    limit,
                })
                .await?;
            print_rendered(&val, RenderView::Deploys, &global)
        }
        SharedCommand::DeployCreate {
            release,
            project,
            env,
            sha,
            description,
        } => {
            let val = global
                .backend()?
                .record_deploy(&oxi_catalog::apm::RecordDeployInput {
                    project_id: project,
                    environment: env,
                    release_name: release,
                    deployed_at_ms: None,
                    git_sha: sha,
                    description,
                })
                .await?;
            print_rendered(&val, RenderView::Pretty, &global)
        }
        SharedCommand::Trends {
            project,
            env,
            transaction,
            segment,
            window,
            bucket_minutes,
        } => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = global
                .backend()?
                .trends(&oxi_catalog::apm::LatencyTrendsQuery {
                    project_id: project,
                    environment: env,
                    transaction_name: transaction,
                    segment,
                    since_ms,
                    until_ms,
                    bucket_minutes,
                })
                .await?;
            print_rendered(&val, RenderView::Trends, &global)
        }
        SharedCommand::Monitors {
            project,
            env,
            limit,
        } => {
            let val = global
                .backend()?
                .monitors(project, env.as_deref(), limit)
                .await?;
            print_rendered(&val, RenderView::Monitors, &global)
        }
        SharedCommand::Flush => {
            let val = global.backend()?.flush().await?;
            print_rendered(&val, RenderView::Generic, &global)
        }
        SharedCommand::Issues {
            project,
            status,
            category,
            limit,
            offset,
        } => {
            let val = global
                .backend()?
                .issues(&IssueListQuery {
                    project_id: project,
                    status,
                    category,
                    limit,
                    offset,
                })
                .await?;
            print_rendered(&val, RenderView::Issues, &global)
        }
        SharedCommand::Issue { action } => run_issue(&global, action).await,
        SharedCommand::Event { id } => {
            let val = global.backend()?.event(&id).await?;
            print_rendered(&val, RenderView::Generic, &global)
        }
        SharedCommand::Logs(cmd) => run_logs(&global, *cmd).await,
    }
}

fn print_rendered(val: &Value, view: RenderView, global: &GlobalArgs) -> Result<()> {
    let text = render_output(val, view, global.format, global.max_bytes, global.full)?;
    println!("{text}");
    Ok(())
}

async fn run_healthcheck(global: &GlobalArgs) -> Result<()> {
    if let Ok(Backend::Remote { url, client, .. }) = global.backend() {
        let resp = client.get(format!("{url}/health/ready")).send().await?;
        anyhow::ensure!(resp.status().is_success(), "remote server is not ready");
        return Ok(());
    }
    let host = if global.host.is_unspecified() {
        "127.0.0.1".parse()?
    } else {
        global.host
    };
    let mut stream =
        TcpStream::connect_timeout(&SocketAddr::new(host, global.port), Duration::from_secs(3))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    stream
        .write_all(b"GET /health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut response = String::new();
    stream.take(4096).read_to_string(&mut response)?;
    anyhow::ensure!(response.starts_with("HTTP/1.1 200"), "server is not ready");
    Ok(())
}

async fn run_auth(global: &GlobalArgs, action: AuthAction) -> Result<()> {
    match action {
        AuthAction::Login {
            url,
            token,
            name,
            project,
            ca_cert,
        } => {
            validate_profile_name(&name)?;
            let clean_url = normalize_server_url(&url)?;
            let effective_ca = ca_cert.as_deref().or(global.ca_cert.as_deref());
            let ca_cert_str = if let Some(path) = effective_ca {
                let abs = std::fs::canonicalize(path)
                    .with_context(|| format!("resolve CA cert {}", path.display()))?;
                let _ = build_http_client(&clean_url, Some(&abs))?;
                Some(abs.display().to_string())
            } else {
                None
            };
            let mut store = load_profiles()?;
            store.profiles.insert(
                name.clone(),
                Profile {
                    url: clean_url.clone(),
                    token: token.trim().to_owned(),
                    default_project: project.max(1),
                    ca_cert: ca_cert_str.clone(),
                },
            );
            store.active = name.clone();
            let saved_path = save_profiles(&store)?;
            let val = json!({
                "status": "logged_in",
                "profile": name,
                "url": clean_url,
                "default_project": project.max(1),
                "ca_cert": ca_cert_str,
                "config_path": saved_path,
            });
            print_rendered(&val, RenderView::Auth, global)
        }
        AuthAction::Status => {
            let backend = global.backend()?;
            let store = load_profiles()?;
            let val = match backend {
                Backend::Local { data_dir } => json!({
                    "mode": "local",
                    "data_dir": data_dir,
                    "storage_initialized": data_dir.join("oxiscope.sqlite").is_file(),
                    "active_profile": store.active,
                    "saved_profiles": store.profiles.len(),
                }),
                Backend::Remote {
                    url,
                    token,
                    profile_name,
                    ca_cert,
                    ..
                } => json!({
                    "mode": "remote",
                    "url": url,
                    "profile": profile_name,
                    "token": redact_token(&token),
                    "ca_cert": ca_cert,
                    "config_path": profiles_path().ok(),
                }),
            };
            print_rendered(&val, RenderView::Auth, global)
        }
        AuthAction::List => {
            let store = load_profiles()?;
            let items: Vec<Value> = store
                .profiles
                .iter()
                .map(|(name, p)| {
                    json!({
                        "name": name,
                        "active": name == &store.active,
                        "url": p.url,
                        "token": redact_token(&p.token),
                        "default_project": p.default_project,
                        "ca_cert": p.ca_cert,
                    })
                })
                .collect();
            let val = json!({
                "active": store.active,
                "items": items,
            });
            print_rendered(&val, RenderView::Auth, global)
        }
        AuthAction::Use { name } => {
            let mut store = load_profiles()?;
            if !store.profiles.contains_key(&name) {
                return Err(CliError::new(
                    "profile_not_found",
                    format!("profile '{name}' not found"),
                )
                .into());
            }
            store.active = name.clone();
            save_profiles(&store)?;
            print_rendered(&json!({"active": name}), RenderView::Auth, global)
        }
        AuthAction::Logout { name, all } => {
            let mut store = load_profiles()?;
            if all {
                store.profiles.clear();
                store.active = "default".into();
            } else {
                let target = name.unwrap_or_else(|| store.active.clone());
                store.profiles.remove(&target);
                if store.active == target {
                    store.active = store
                        .profiles
                        .keys()
                        .next()
                        .cloned()
                        .unwrap_or_else(|| "default".into());
                }
            }
            save_profiles(&store)?;
            print_rendered(
                &json!({"status": "logged_out", "remaining_profiles": store.profiles.len()}),
                RenderView::Auth,
                global,
            )
        }
    }
}

async fn run_issue(global: &GlobalArgs, action: IssueAction) -> Result<()> {
    let backend = global.backend()?;
    match action {
        IssueAction::List {
            project,
            status,
            category,
            limit,
            offset,
        } => {
            let val = backend
                .issues(&IssueListQuery {
                    project_id: project,
                    status,
                    category,
                    limit,
                    offset,
                })
                .await?;
            print_rendered(&val, RenderView::Issues, global)
        }
        IssueAction::Get { id } => {
            let val = backend.issue_get(&id).await?;
            print_rendered(&val, RenderView::Generic, global)
        }
        IssueAction::Context { id } => {
            let val = backend.issue_context(&id).await?;
            print_rendered(&val, RenderView::IssueContext, global)
        }
        IssueAction::Resolve { id } => {
            let val = backend.issue_set_status(&id, "resolved").await?;
            print_rendered(&val, RenderView::Generic, global)
        }
        IssueAction::Ignore { id } => {
            let val = backend.issue_set_status(&id, "ignored").await?;
            print_rendered(&val, RenderView::Generic, global)
        }
        IssueAction::Reopen { id } => {
            let val = backend.issue_set_status(&id, "unresolved").await?;
            print_rendered(&val, RenderView::Generic, global)
        }
    }
}

async fn run_logs(global: &GlobalArgs, cmd: LogsCmd) -> Result<()> {
    let backend = global.backend()?;
    match cmd.action {
        None => run_logs_query(global, &backend, cmd.filter).await,
        Some(LogsAction::Query(q)) => run_logs_query(global, &backend, q).await,
        Some(LogsAction::Patterns {
            project,
            env,
            service,
            level,
            window,
            limit,
        }) => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = backend
                .logs_patterns(&LogPatternQuery {
                    project_id: project,
                    environment: env,
                    service_name: service,
                    level,
                    since_ms,
                    until_ms,
                    limit,
                })
                .await?;
            print_rendered(&val, RenderView::LogPatterns, global)
        }
        Some(LogsAction::Stats {
            project,
            env,
            service,
            window,
        }) => {
            let (since_ms, until_ms) = parse_window(&window, now_ms())?;
            let val = backend
                .logs_stats(&LogStatsQuery {
                    project_id: project,
                    environment: env,
                    service_name: service,
                    since_ms,
                    until_ms,
                })
                .await?;
            print_rendered(&val, RenderView::LogStats, global)
        }
        Some(LogsAction::Tail {
            project,
            env,
            service,
            level,
            trace_id,
            search,
            interval_ms,
            duration_secs,
            limit,
        }) => {
            run_logs_tail(
                global,
                &backend,
                TailArgs {
                    project,
                    env,
                    service,
                    level,
                    trace_id,
                    search,
                    interval_ms: interval_ms.clamp(100, 30_000),
                    duration_secs,
                    limit,
                },
            )
            .await
        }
        Some(LogsAction::Send {
            message,
            stdin,
            project,
            service,
            env,
            release,
            level,
            trace_id,
        }) => {
            let defaults = CliLogDefaults {
                service_name: service,
                environment: env,
                release_name: release,
                default_level: level,
                trace_id,
            };
            let ts = now_ms();
            let mut batch: Vec<ExtractedLog> = Vec::new();
            let mut total_accepted = 0u64;
            let mut unique_patterns = 0u64;
            if let Some(msg) = message
                && let Some(parsed) = parse_cli_log_line(&msg, &defaults, ts)
            {
                batch.push(parsed);
            }
            if stdin {
                let handle = std::io::stdin();
                for line in handle.lock().lines() {
                    let line = line?;
                    if let Some(parsed) = parse_cli_log_line(&line, &defaults, now_ms()) {
                        batch.push(parsed);
                    }
                    if batch.len() >= 500 {
                        let res = backend.logs_ingest(project, &batch).await?;
                        total_accepted += res["accepted"].as_u64().unwrap_or(0);
                        unique_patterns =
                            unique_patterns.max(res["patterns"].as_u64().unwrap_or(0));
                        batch.clear();
                    }
                }
            }
            if !batch.is_empty() {
                let res = backend.logs_ingest(project, &batch).await?;
                total_accepted += res["accepted"].as_u64().unwrap_or(0);
                unique_patterns = unique_patterns.max(res["patterns"].as_u64().unwrap_or(0));
            }
            print_rendered(
                &json!({
                    "status": "ok",
                    "accepted": total_accepted,
                    "patterns": unique_patterns,
                }),
                RenderView::Generic,
                global,
            )
        }
    }
}

async fn run_logs_query(global: &GlobalArgs, backend: &Backend, q: LogsQueryArgs) -> Result<()> {
    let (since_ms, until_ms) = parse_window(&q.window, now_ms())?;
    let val = backend
        .logs_query(&LogListQuery {
            project_id: q.project,
            environment: q.env,
            service_name: q.service,
            level: q.level,
            trace_id: q.trace_id,
            span_id: q.span_id,
            pattern_fingerprint: q.pattern,
            search: q.search,
            since_ms,
            until_ms,
            limit: q.limit,
            offset: q.offset,
        })
        .await?;
    print_rendered(&val, RenderView::Logs, global)
}

struct TailArgs {
    project: i64,
    env: Option<String>,
    service: Option<String>,
    level: Option<String>,
    trace_id: Option<String>,
    search: Option<String>,
    interval_ms: u64,
    duration_secs: u64,
    limit: usize,
}

async fn run_logs_tail(global: &GlobalArgs, backend: &Backend, args: TailArgs) -> Result<()> {
    let start = tokio::time::Instant::now();
    let deadline =
        (args.duration_secs > 0).then(|| start + Duration::from_secs(args.duration_secs));
    let mut cursor_ms = now_ms() - 30_000;
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut seen_order: VecDeque<String> = VecDeque::new();

    loop {
        let until_ms = now_ms() + 1_000;
        let page = backend
            .logs_query(&LogListQuery {
                project_id: args.project,
                environment: args.env.clone(),
                service_name: args.service.clone(),
                level: args.level.clone(),
                trace_id: args.trace_id.clone(),
                span_id: None,
                pattern_fingerprint: None,
                search: args.search.clone(),
                since_ms: cursor_ms,
                until_ms,
                limit: args.limit,
                offset: 0,
            })
            .await?;

        if let Some(items) = page["items"].as_array() {
            // Print oldest-first
            for item in items.iter().rev() {
                let id = item["id"].as_str().unwrap_or("");
                if !id.is_empty() && !seen_ids.contains(id) {
                    if let Some(ts) = item["timestamp_ms"].as_i64() {
                        cursor_ms = cursor_ms.max(ts);
                    }
                    seen_ids.insert(id.to_owned());
                    seen_order.push_back(id.to_owned());
                    if seen_order.len() > 2048
                        && let Some(old) = seen_order.pop_front()
                    {
                        seen_ids.remove(&old);
                    }
                    match global.format {
                        OutputFormat::Md => {
                            println!(
                                "- `{}` [{}/{}] {}",
                                item["timestamp_ms"].as_i64().unwrap_or(0),
                                item["level"].as_str().unwrap_or("info"),
                                item["service"].as_str().unwrap_or("app"),
                                item["body"].as_str().unwrap_or("")
                            );
                        }
                        OutputFormat::Json | OutputFormat::Jsonl => {
                            println!("{}", serde_json::to_string(item)?);
                        }
                    }
                }
            }
        }

        if let Some(end) = deadline
            && tokio::time::Instant::now() >= end
        {
            break;
        }
        let sleep_dur = match deadline {
            Some(end) => Duration::from_millis(args.interval_ms)
                .min(end.saturating_duration_since(tokio::time::Instant::now())),
            None => Duration::from_millis(args.interval_ms),
        };
        if sleep_dur.is_zero() {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep(sleep_dur) => {}
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    Ok(())
}

pub fn schema_document() -> Value {
    json!({
        "schema_version": 1,
        "cli": "oxi",
        "companion": "oxiscope",
        "connection_modes": {
            "remote": "Selected via `--url` (`OXISCOPE_URL`), `--profile` (`OXISCOPE_PROFILE`), or active profile from `oxi auth login` when no local `--data-dir` is active.",
            "local": "Selected via `--data-dir` (`OXISCOPE_DATA_DIR`) or `./oxiscope-data/oxiscope.sqlite`."
        },
        "global_flags": ["--data-dir", "--url", "--token", "--profile", "--ca-cert <PATH>", "--format <json|jsonl|md>", "--max-bytes <N>", "--full"],
        "window_formats": ["30s", "15m", "1h", "24h", "7d", "<rfc3339_or_epoch_ms>..<rfc3339_or_epoch_ms>"],
        "level_filters": ["trace", "debug", "info", "warn", "error", "fatal", "info+", "warn+", "error+"],
        "error_codes": ["invalid_arguments", "storage_not_initialized", "missing_credentials", "profile_not_found", "unauthorized", "event_not_found", "issue_not_found", "trace_not_found", "endpoint_not_found", "operation_failed"],
        "commands": [
            {"name": "schema", "purpose": "Self-describing CLI capabilities and workflow schema"},
            {"name": "diagnose", "purpose": "One-shot cross-signal root-cause synthesis", "flags": ["--project", "--env", "--window"]},
            {"name": "logs query", "purpose": "Search structured logs by level, service, trace_id, pattern, search", "flags": ["--project", "--env", "--service", "--level", "--trace-id", "--pattern", "--search", "--window", "--limit", "--offset"]},
            {"name": "logs patterns", "purpose": "Cluster log templates with spike delta_pct and is_new flag"},
            {"name": "logs stats", "purpose": "Log volume, error_rate, level breakdown, and per-minute timeseries"},
            {"name": "logs tail", "purpose": "Poll logs with bounded --duration-secs"},
            {"name": "logs send", "purpose": "Ship NDJSON or plaintext logs from inline arg or --stdin"},
            {"name": "issue context <id>", "purpose": "Rich issue triage bundle with in_app_frames, linked_trace, correlated_logs, next_commands"},
            {"name": "issue resolve|ignore|reopen <id>", "purpose": "Update issue lifecycle status"},
            {"name": "projects", "purpose": "List configured projects and endpoint naming mode"},
            {"name": "project-create <slug>", "purpose": "Create a new project and print its DSN", "flags": ["--name", "--endpoint-naming <handler|route>"]},
            {"name": "project-update <id>", "purpose": "Update project display name or endpoint_naming (`handler` | `route`)", "flags": ["--name", "--endpoint-naming <handler|route>"]},
            {"name": "endpoints", "purpose": "Rank APM endpoints by impact, misery, or throughput"},
            {"name": "endpoint <tx>", "purpose": "Histogram, segments, aggregate_trace tree (fastest/slowest/node_id), SQL queries, N+1 markers, exemplar traces"},
            {"name": "trace-node <tx> <node_id>", "purpose": "Inspect a single #node_id from aggregate_trace (full SQL, occurrence %, multi-frame call_stack)"},
            {"name": "n-plus-one", "purpose": "Top N+1 SQL offenders with source file:line"},
            {"name": "trace <id>", "purpose": "Full trace waterfall, linked errors, and correlated logs"},
            {"name": "releases", "purpose": "Release Health session crash-free rates"},
            {"name": "deploys", "purpose": "Deploy timeline (auto-tracked releases & explicit markers) with crash-free rates"},
            {"name": "deploy-create <release>", "purpose": "Record an explicit deploy marker for timeline alignment"},
            {"name": "trends", "purpose": "Cross-window latency trends, deploy before/after comparison, and anomaly detection"},
            {"name": "monitors", "purpose": "Cron Monitor check-in health"},
            {"name": "backup <output>", "purpose": "Create a verified online SQLite snapshot via VACUUM INTO (local mode only)"},
            {"name": "mcp", "purpose": "Official rmcp stdio MCP server (local SQLite or remote HTTP via --url/--profile)", "flags": ["--allow-writes"]},
            {"name": "auth login|status|list|use|logout", "purpose": "Manage saved remote server profiles"}
        ],
        "agent_workflow": [
            "1. Run `oxi diagnose --format md` for an instant cross-signal briefing and recommended next commands.",
            "2. Drill down with `oxi issue context <id>` or `oxi trace <trace_id>` or `oxi logs patterns --level warn+`.",
            "3. Search exact correlated logs with `oxi logs query --trace-id <trace_id>` or `oxi logs query --pattern <fp>`.",
            "4. Close resolved incidents with `oxi issue resolve <id>`."
        ]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_relative_and_bounded_windows() {
        let now = 1_764_974_880_000_i64;
        assert_eq!(parse_window("15m", now).unwrap(), (now - 900_000, now));
        assert_eq!(parse_window("2h", now).unwrap(), (now - 7_200_000, now));
        assert_eq!(
            parse_window("7d", now).unwrap(),
            (now - 7 * 86_400_000, now)
        );
        let (a, b) = parse_window("2025-12-05T19:00:00Z..now", now).unwrap();
        assert_eq!(b, now);
        assert!(a < b);
        assert!(parse_window("bad", now).is_err());
        assert!(parse_window("2000..1000", now).is_err());
    }
}
