//! `oxi` binary: standalone agent-native CLI for local or remote Oxiscope servers.

use clap::Parser;
use oxi_cli::{OxiCliArgs, exit_for_result, print_error, run_shared};

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let args = match OxiCliArgs::try_parse() {
        Ok(a) => a,
        Err(error) if !error.use_stderr() => error.exit(),
        Err(error) => {
            print_error("invalid_arguments", &error.to_string());
            return std::process::ExitCode::from(2);
        }
    };
    exit_for_result(run_shared(args.global, args.command).await)
}
