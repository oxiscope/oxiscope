use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use fs2::FileExt;
use oxi_catalog::Store;
use serde_json::json;
use std::{
    io::{Read, Write},
    net::{IpAddr, SocketAddr, TcpStream},
    path::PathBuf,
    time::Duration,
};

#[derive(Parser)]
#[command(
    name = "oxiscope",
    version,
    about = "Agent-native error tracking. One binary, one SQLite database."
)]
struct Args {
    #[arg(
        long,
        global = true,
        env = "OXISCOPE_DATA_DIR",
        default_value = "oxiscope-data"
    )]
    data_dir: PathBuf,
    #[arg(
        long,
        global = true,
        env = "OXISCOPE_HOST",
        default_value = "127.0.0.1"
    )]
    host: IpAddr,
    #[arg(long, global = true, env = "PORT", default_value = "8080")]
    port: u16,
    #[arg(long, global = true, env = "OXISCOPE_BASE_URL")]
    base_url: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(Parser)]
struct ServeOptions {
    /// Maximum logical bytes waiting for indexing (SQLite/WAL may use more disk).
    #[arg(long, env = "OXISCOPE_QUEUE_MAX_BYTES", default_value_t = 268435456, value_parser = clap::value_parser!(u64).range(1..))]
    queue_max_bytes: u64,
    /// Minimum interval between indexing batches. Increase to exercise a slow consumer.
    #[arg(long, env = "OXISCOPE_INDEX_DELAY_MS", default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=60000))]
    index_delay_ms: u64,
    /// Logical bytes per indexing batch; an oversized first event is processed alone.
    #[arg(long, env = "OXISCOPE_INDEX_BATCH_BYTES", default_value_t = 4194304, value_parser = clap::value_parser!(u64).range(1..=4194304))]
    index_batch_bytes: u64,
    /// Continue bounded indexing batches while making progress, checking receipts between batches.
    #[arg(long, env = "OXISCOPE_INDEX_CATCH_UP", default_value_t = false, action = clap::ArgAction::Set)]
    index_catch_up: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Start the HTTP API (default). Creates local credentials on first run.
    Serve {
        #[command(flatten)]
        options: ServeOptions,
    },

    /// Initialize storage and print DSN + private API token as JSON. Keep output private.
    Config,
    /// Query recent issues directly from local storage as JSON.
    Issues {
        #[arg(long, default_value = "20", value_parser = parse_limit)]
        limit: usize,
        #[arg(long, default_value = "0", value_parser = parse_offset)]
        offset: usize,
    },
    /// Read a full event directly from local storage as JSON.
    Event { id: String },
    /// Inspect durable pending and indexed event counts as JSON.
    Queue,
    /// Read-only MCP over stdio. Uses local filesystem access, no Node.js needed.
    Mcp,
    /// Check HTTP readiness. No external curl/wget dependency.
    Healthcheck,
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
    match run(args).await {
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

fn print_error(code: &str, message: &str) {
    eprintln!(
        "{}",
        json!({"schema_version":1,"error":{"code":code,"message":message}})
    );
}

#[derive(Debug)]
struct CliError {
    code: &'static str,
    message: &'static str,
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for CliError {}

fn parse_limit(input: &str) -> std::result::Result<usize, String> {
    let value = input.parse::<usize>().map_err(|e| e.to_string())?;
    if (1..=100).contains(&value) {
        Ok(value)
    } else {
        Err("limit must be between 1 and 100".into())
    }
}

fn parse_offset(input: &str) -> std::result::Result<usize, String> {
    let value = input.parse::<usize>().map_err(|e| e.to_string())?;
    if value <= 1_000_000 {
        Ok(value)
    } else {
        Err("offset must be at most 1000000".into())
    }
}

async fn run(args: Args) -> Result<()> {
    if matches!(args.command, Some(Command::Healthcheck)) {
        let host = if args.host.is_unspecified() {
            "127.0.0.1".parse()?
        } else {
            args.host
        };
        let mut stream =
            TcpStream::connect_timeout(&SocketAddr::new(host, args.port), Duration::from_secs(3))?;
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        stream.set_write_timeout(Some(Duration::from_secs(3)))?;
        stream.write_all(
            b"GET /health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )?;
        let mut response = String::new();
        stream.take(4096).read_to_string(&mut response)?;
        anyhow::ensure!(response.starts_with("HTTP/1.1 200"), "server is not ready");
        return Ok(());
    }
    if matches!(
        args.command,
        Some(Command::Issues { .. } | Command::Event { .. } | Command::Mcp | Command::Queue)
    ) && !args.data_dir.join("oxiscope.sqlite").is_file()
    {
        return Err(CliError {
            code: "storage_not_initialized",
            message: "storage does not exist; run config or serve with this data directory first",
        }
        .into());
    }
    let store = Store::open(&args.data_dir)?;
    match args.command.unwrap_or(Command::Serve {
        options: ServeOptions {
            queue_max_bytes: 268435456,
            index_delay_ms: 10,
            index_batch_bytes: oxi_catalog::MAX_INDEX_BATCH_BYTES as u64,
            index_catch_up: false,
        },
    }) {
        Command::Config => {
            let keys = store.credentials()?;
            let default_url = format!(
                "http://{}",
                SocketAddr::new("127.0.0.1".parse()?, args.port)
            );
            let base = args.base_url.as_deref().unwrap_or(&default_url);
            let mut dsn = url::Url::parse(base).context("invalid base URL")?;
            anyhow::ensure!(
                matches!(dsn.scheme(), "http" | "https")
                    && dsn.host_str().is_some()
                    && dsn.path() == "/"
                    && dsn.query().is_none()
                    && dsn.fragment().is_none()
                    && dsn.username().is_empty()
                    && dsn.password().is_none(),
                "base URL must be an http(s) origin without path, credentials, query or fragment"
            );
            dsn.set_username(&keys.ingest_key)
                .map_err(|_| anyhow::anyhow!("invalid base URL"))?;
            dsn.set_path("/1");
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({"dsn":dsn.as_str(),"api_token":keys.api_token,"project_id":1,"base_url":base,"data_dir":args.data_dir})
                )?
            );
        }
        Command::Issues { limit, offset } => println!("{}", store.issues(limit, offset)?),
        Command::Event { id } => println!(
            "{}",
            store.event(&id)?.ok_or(CliError {
                code: "event_not_found",
                message: "event not found",
            })?
        ),
        Command::Mcp => oxi_mcp::run(store)?,
        Command::Queue => println!("{}", store.queue_stats()?),
        Command::Serve {
            options:
                ServeOptions {
                    queue_max_bytes,
                    index_delay_ms,
                    index_batch_bytes,
                    index_catch_up,
                },
        } => {
            let lock = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(args.data_dir.join("server.lock"))?;
            lock.try_lock_exclusive()
                .context("another server already owns this data directory")?;
            let listener =
                tokio::net::TcpListener::bind(SocketAddr::new(args.host, args.port)).await?;
            eprintln!(
                "Oxiscope listening on {} (data: {}). Run `oxiscope --data-dir <directory> config` for credentials.",
                listener.local_addr()?,
                args.data_dir.display()
            );
            axum::serve(
                listener,
                oxi_server::router(oxi_server::App::with_config(
                    store,
                    oxi_server::IngestConfig {
                        max_pending_bytes: queue_max_bytes,
                        index_delay: Duration::from_millis(index_delay_ms),
                        index_batch_bytes: index_batch_bytes as usize,
                        index_catch_up,
                    },
                )?),
            )
            .with_graceful_shutdown(shutdown())
            .await?;
            drop(lock);
        }
        Command::Healthcheck => unreachable!(),
    }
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
        for (value, expected) in [("true", true), ("false", false)] {
            let parsed =
                Args::try_parse_from(["oxiscope", "serve", "--index-catch-up", value]).unwrap();
            let Some(Command::Serve { options }) = parsed.command else {
                panic!("expected serve");
            };
            assert_eq!(options.index_catch_up, expected);
        }
    }
}
