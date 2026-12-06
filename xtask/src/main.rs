//! Development tooling only; never linked into the deployed server.
mod apm_bench;
mod benchmark;
mod burst;
mod capacity;
mod check;
mod harness;
mod package;

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Task,
}

#[derive(Subcommand)]
enum Task {
    /// Open-loop Rails APM + Error ingestion benchmark with reconciliation.
    ApmBench(apm_bench::Options),
    /// Open-loop burst load, kill/restart recovery and capacity verification.
    Burst(burst::Options),
    /// Measure a running remote server with bounded open-loop load and queue samples.
    Capacity(capacity::Options),
    /// Measure release-server resources, throughput and latency locally.
    Benchmark(benchmark::Options),
    /// Run formatting, Clippy and tests for all active POC crates and tooling.
    Check,

    /// Run real Node, Chromium and Rust SDKs against an isolated local server.
    SdkHarness {
        #[arg(long)]
        install: bool,
        #[arg(long)]
        skip_browser: bool,
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Package an already built native target, including its SHA-256 checksum.
    Package { target: String },
}

#[tokio::main]
async fn main() -> Result<()> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_owned();
    match Args::parse().command {
        Task::ApmBench(options) => apm_bench::run(&root, options).await,
        Task::Capacity(options) => capacity::run(&root, options).await,
        Task::Burst(options) => burst::run(&root, options).await,
        Task::Benchmark(options) => benchmark::run(&root, options).await,
        Task::Check => check::run(&root),
        Task::SdkHarness {
            install,
            skip_browser,
            report,
        } => {
            harness::run(
                &root,
                install,
                skip_browser,
                report.unwrap_or_else(|| root.join("target/sdk-harness.json")),
            )
            .await
        }
        Task::Package { target } => {
            let archive = package::build(&root, &target)?;
            println!("{}", archive.display());
            Ok(())
        }
    }
}
