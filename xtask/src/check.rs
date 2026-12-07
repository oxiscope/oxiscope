//! One local entry point for the same fast checks enforced in CI.
use anyhow::{Context, Result, ensure};
use std::{path::Path, process::Command};

pub fn run(root: &Path) -> Result<()> {
    let packages = [
        "xtask",
        "oxiscope",
        "oxiscope-cli",
        "oxiscope-ingest",
        "oxiscope-catalog",
        "oxiscope-mcp",
    ];
    for task in ["fmt", "clippy", "test"] {
        let mut command = Command::new("cargo");
        command.current_dir(root).arg(task);
        if task == "fmt" {
            command.arg("--check");
        } else {
            command.arg("--locked");
        }
        for package in packages {
            command.args(["-p", package]);
        }
        if task == "clippy" {
            command.args(["--all-targets", "--", "-D", "warnings"]);
        } else if task == "test" {
            // Include tooling example tests, including allocation accounting.
            command.arg("--all-targets");
        }
        eprintln!("Running {task}");
        let status = command
            .status()
            .with_context(|| format!("start cargo {task}"))?;
        ensure!(status.success(), "cargo {task} failed");
    }
    Ok(())
}
