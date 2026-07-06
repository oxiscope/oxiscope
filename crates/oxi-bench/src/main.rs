//! POC benchmark: generate realistic Rails/CloudFront-shaped access logs at
//! configurable scale, write them as oxiscope segments (zstd-3 Parquet, RFC
//! 0003 layout), and measure write throughput, compression, and DataFusion
//! query latency for the founder's real question shapes (daily traffic,
//! error rates, needle lookups, p95, WoW growth).

mod generate;
mod query;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "oxi-bench", about = "oxiscope storage POC benchmark")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate access_logs + usage segments under --out
    Gen(generate::GenArgs),
    /// Run the benchmark query suite against --data
    Query(query::QueryArgs),
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Cli::parse().cmd {
        Cmd::Gen(args) => generate::run(args),
        Cmd::Query(args) => query::run(args).await,
    }
}
