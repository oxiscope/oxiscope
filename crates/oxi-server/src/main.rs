use anyhow::Context;
use clap::{Parser, Subcommand};
use fs2::FileExt;
use oxi_catalog::Store;
use oxi_cli::{GlobalArgs, SharedCommand, exit_for_result, print_error, run_shared};
use std::{net::SocketAddr, time::Duration};

#[derive(Parser)]
#[command(
    name = "oxiscope",
    version,
    about = "Agent-native error tracking, APM & structured logs. One binary, one SQLite database."
)]
struct Args {
    #[command(flatten)]
    global: GlobalArgs,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Parser)]
struct ServeOptions {
    /// Maximum logical bytes waiting for indexing (SQLite/WAL may use more disk).
    #[arg(long, env = "OXISCOPE_QUEUE_MAX_BYTES", default_value_t = 268435456, value_parser = clap::value_parser!(u64).range(1..))]
    queue_max_bytes: u64,
    /// Delay between indexing batches; catch-up skips it after nonempty batches.
    #[arg(long, env = "OXISCOPE_INDEX_DELAY_MS", default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=60000))]
    index_delay_ms: u64,
    /// Logical bytes per indexing batch; an oversized first event is processed alone.
    #[arg(long, env = "OXISCOPE_INDEX_BATCH_BYTES", default_value_t = 4194304, value_parser = clap::value_parser!(u64).range(1..=4194304))]
    index_batch_bytes: u64,
    /// Continue bounded indexing batches while making progress, checking receipts between batches.
    #[arg(long, env = "OXISCOPE_INDEX_CATCH_UP", default_value_t = false, action = clap::ArgAction::Set)]
    index_catch_up: bool,
    /// Concurrent HTTP ingest slots.
    #[arg(long, env = "OXISCOPE_HTTP_SLOTS", default_value_t = 128, value_parser = clap::value_parser!(u64).range(16..=65536))]
    http_slots: u64,
    /// Concurrent decompression/parse slots.
    #[arg(long, env = "OXISCOPE_DECODE_SLOTS", default_value_t = 8, value_parser = clap::value_parser!(u64).range(1..=512))]
    decode_slots: u64,
    /// Interval between APM rollup flushes to SQLite in milliseconds.
    #[arg(long, env = "OXISCOPE_APM_FLUSH_MS", default_value_t = 1000, value_parser = clap::value_parser!(u64).range(50..=60000))]
    apm_flush_ms: u64,
    /// Idle window (ms) to buffer split-batch OTLP spans while waiting for the root span (0 disables buffering).
    #[arg(long, env = "OXISCOPE_OTLP_TRACE_IDLE_MS", default_value_t = 5000, value_parser = clap::value_parser!(u64).range(0..=60000))]
    otlp_trace_idle_ms: u64,
    /// Optional upstream Sentry DSN to mirror error events asynchronously during migration.
    #[arg(long, env = "OXISCOPE_FORWARD_ERRORS_DSN")]
    forward_errors_dsn: Option<String>,
    /// Optional webhook URL for issue.created and issue.regression JSON alerts (Slack/Discord/error-ingress).
    #[arg(long, env = "OXISCOPE_ALERT_WEBHOOK_URL")]
    alert_webhook_url: Option<String>,
    /// Optional HMAC-SHA256 shared secret for signing outgoing alert webhooks (`sentry-hook-signature` / `x-oxiscope-signature`).
    #[arg(long, env = "OXISCOPE_ALERT_WEBHOOK_SECRET")]
    alert_webhook_secret: Option<String>,
    /// Days to retain raw APM traces, profiles, structured logs, and check-ins before automatic pruning.
    #[arg(long, env = "OXISCOPE_TRACE_RETENTION_DAYS", default_value_t = 7, value_parser = clap::value_parser!(u32).range(1..=3650))]
    trace_retention_days: u32,
    /// Days to retain 1-minute APM, SQL, segment, release-health, and log rollups before automatic pruning.
    #[arg(long, env = "OXISCOPE_ROLLUP_RETENTION_DAYS", default_value_t = 90, value_parser = clap::value_parser!(u32).range(1..=3650))]
    rollup_retention_days: u32,
    /// Mean runtime allocation count per request triggering a High Memory Allocations warning (0 disables).
    #[arg(long, env = "OXISCOPE_HIGH_ALLOCATIONS_WARN", default_value_t = oxi_catalog::apm::HIGH_ALLOCATIONS_WARN)]
    high_allocations_warn: u64,
    /// Mean allocation count per request escalating High Memory Allocations findings to critical/error.
    #[arg(long, env = "OXISCOPE_HIGH_ALLOCATIONS_CRITICAL", default_value_t = oxi_catalog::apm::HIGH_ALLOCATIONS_CRITICAL)]
    high_allocations_critical: u64,
    /// Optional packaged NSH Web bundle directory served under `/ui/`.
    #[arg(long, env = "OXISCOPE_UI_DIR")]
    ui_dir: Option<std::path::PathBuf>,
    /// Enable triage write tools (such as `update_issue_status`) on `/mcp`.
    #[arg(long, env = "OXISCOPE_MCP_ALLOW_WRITES", default_value_t = false)]
    mcp_allow_writes: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Start the HTTP API (default). Creates local credentials on first run.
    Serve {
        #[command(flatten)]
        options: ServeOptions,
    },
    #[command(flatten)]
    Shared(SharedCommand),
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let args = match Args::try_parse().and_then(|mut args| {
        // Let clap apply and validate serve environment settings for implicit serve too.
        if args.command.is_none() {
            args.command = Some(Command::Serve {
                options: ServeOptions::try_parse_from(["oxiscope"])?,
            });
        }
        Ok(args)
    }) {
        Ok(args) => args,
        Err(error) if !error.use_stderr() => error.exit(),
        Err(error) => {
            print_error("invalid_arguments", &error.to_string());
            return std::process::ExitCode::from(2);
        }
    };

    let res = match args.command.expect("default serve populated") {
        Command::Serve { options } => run_serve(args.global, options).await,
        Command::Shared(cmd) => run_shared(args.global, cmd).await,
    };
    exit_for_result(res)
}

async fn run_serve(global: GlobalArgs, options: ServeOptions) -> anyhow::Result<()> {
    let data_dir = global.require_local_dir_for_serve();
    let store = Store::open(&data_dir)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(data_dir.join("server.lock"))?;
    lock.try_lock_exclusive()
        .context("another server already owns this data directory")?;
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(global.host, global.port)).await?;
    eprintln!(
        "Oxiscope listening on {} (data: {}). Run `oxiscope --data-dir <directory> config` for credentials.",
        listener.local_addr()?,
        data_dir.display()
    );
    axum::serve(
        listener,
        oxi_server::router(oxi_server::App::with_configs(
            store,
            oxi_server::IngestConfig {
                max_pending_bytes: options.queue_max_bytes,
                index_delay: Duration::from_millis(options.index_delay_ms),
                index_batch_bytes: options.index_batch_bytes as usize,
                index_catch_up: options.index_catch_up,
            },
            oxi_server::ApmConfig {
                flush_interval: Duration::from_millis(options.apm_flush_ms),
                http_slots: options.http_slots as usize,
                decode_slots: options.decode_slots as usize,
                trace_retention_days: options.trace_retention_days,
                rollup_retention_days: options.rollup_retention_days,
                forward_errors_dsn: options.forward_errors_dsn,
                alert_webhook_url: options.alert_webhook_url,
                alert_webhook_secret: options.alert_webhook_secret,
                alert_base_url: global.base_url.clone(),
                high_allocations_warn: options.high_allocations_warn,
                high_allocations_critical: options.high_allocations_critical,
                max_logs_per_sec: oxi_server::ApmConfig::default().max_logs_per_sec,
                otlp_trace_idle: Duration::from_millis(options.otlp_trace_idle_ms),
                ui_dir: options.ui_dir.or_else(|| {
                    if let Ok(exe) = std::env::current_exe()
                        && let Some(parent) = exe.parent()
                    {
                        let sibling_ui = parent.join("ui");
                        if sibling_ui.join("index.html").is_file() {
                            return Some(sibling_ui);
                        }
                    }
                    let default_ui =
                        std::path::PathBuf::from("apps/oxiscope-app/.nsh/out/Oxiscope");
                    default_ui
                        .join("index.html")
                        .is_file()
                        .then_some(default_ui)
                }),
                mcp_allow_writes: options.mcp_allow_writes,
                ..Default::default()
            },
        )?),
    )
    .with_graceful_shutdown(shutdown())
    .await?;
    drop(lock);
    Ok(())
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catch_up_accepts_explicit_boolean_values_and_defaults_off() {
        let defaults = ServeOptions::try_parse_from(["oxiscope"]).unwrap();
        assert!(!defaults.index_catch_up);
        assert_eq!(defaults.trace_retention_days, 7);
        assert_eq!(defaults.rollup_retention_days, 90);
        for (value, expected) in [("true", true), ("false", false)] {
            let parsed =
                Args::try_parse_from(["oxiscope", "serve", "--index-catch-up", value]).unwrap();
            let Some(Command::Serve { options }) = parsed.command else {
                panic!("expected serve");
            };
            assert_eq!(options.index_catch_up, expected);
        }

        let ret = Args::try_parse_from([
            "oxiscope",
            "serve",
            "--trace-retention-days",
            "14",
            "--rollup-retention-days",
            "180",
        ])
        .unwrap();
        let Some(Command::Serve { options }) = ret.command else {
            panic!("expected serve");
        };
        assert_eq!(options.trace_retention_days, 14);
        assert_eq!(options.rollup_retention_days, 180);
    }
}
