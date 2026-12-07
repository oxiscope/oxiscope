use oxi_catalog::Store;
use serde_json::{Value, json};
use std::{
    io::Write,
    net::TcpListener,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

fn command(dir: &Path, port: u16) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxiscope"));
    cmd.args([
        "--data-dir",
        dir.to_str().unwrap(),
        "--host",
        "127.0.0.1",
        "--port",
        &port.to_string(),
        "--base-url",
        "http://localhost:8080",
    ]);
    cmd
}

#[test]
fn cli_config_queries_and_stdio_protocol() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = command(dir.path(), 8080).arg("config").output().unwrap();
    assert!(cfg.status.success());
    let cfg: Value = serde_json::from_slice(&cfg.stdout).unwrap();
    let again = command(dir.path(), 8080).arg("config").output().unwrap();
    assert_eq!(cfg, serde_json::from_slice::<Value>(&again.stdout).unwrap());
    assert!(cfg["dsn"].as_str().unwrap().ends_with("@localhost:8080/1"));
    assert_eq!(cfg["api_token"].as_str().unwrap().len(), 64);
    let mut store = Store::open(dir.path()).unwrap();
    let id = store
        .ingest(vec![json!({"message":"cli test"})])
        .unwrap()
        .event_ids
        .remove(0);
    let out = command(dir.path(), 8080).arg("issues").output().unwrap();
    assert!(out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["items"][0]["count"],
        1
    );
    let out = command(dir.path(), 8080)
        .args(["event", &id])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["message"],
        "cli test"
    );
    assert!(
        !command(dir.path(), 8080)
            .args(["event", "missing"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let out = command(dir.path(), 8080).arg("queue").output().unwrap();
    assert!(out.status.success());
    let stats: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(stats["pending_events"], 0);
    assert_eq!(stats["indexed_events"], 1);

    let out = command(dir.path(), 8080)
        .args(["project-create", "rails-app", "--name", "Rails App"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let created: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(created["project"]["id"], 2);
    assert!(
        created["dsn"]
            .as_str()
            .unwrap()
            .ends_with("@localhost:8080/2")
    );

    let out = command(dir.path(), 8080).arg("projects").output().unwrap();
    assert!(out.status.success());
    let projs: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(projs["items"].as_array().unwrap().len(), 2);

    let out = command(dir.path(), 8080).arg("endpoints").output().unwrap();
    assert!(out.status.success());
    let eps: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(eps["items"].is_array());
    let mut child = command(dir.path(), 8080)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(
        concat!(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-11-25\",\"capabilities\":{},\"clientInfo\":{\"name\":\"test\",\"version\":\"1.0\"}}}\n",
            "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n"
        )
        .as_bytes(),
    )
    .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let lines: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["id"], 1);
    assert!(lines[0]["result"]["capabilities"]["tools"].is_object());
    assert_eq!(lines[1]["id"], 2);
    assert_eq!(lines[1]["result"]["tools"].as_array().unwrap().len(), 18);
}

fn assert_json_error(output: std::process::Output, exit: i32, code: &str) {
    assert_eq!(output.status.code(), Some(exit));
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["error"]["code"], code);
    assert!(!error["error"]["message"].as_str().unwrap().is_empty());
}

#[test]
fn agent_errors_are_json_and_queries_do_not_initialize_missing_storage() {
    let parent = tempfile::tempdir().unwrap();
    let dir = parent.path().join("missing");
    for args in [
        vec!["issues"],
        vec!["event", "missing"],
        vec!["mcp"],
        vec!["queue"],
        vec!["projects"],
        vec!["endpoints"],
    ] {
        assert_json_error(
            command(&dir, 8080).args(args).output().unwrap(),
            1,
            "storage_not_initialized",
        );
        assert!(!dir.exists());
    }
    for args in [
        vec!["issues", "--limit", "0"],
        vec!["issues", "--limit", "101"],
        vec!["issues", "--limit", "no"],
        vec!["issues", "--offset", "1000001"],
        vec!["issues", "--offset", "no"],
        vec!["unknown-command"],
        vec!["serve", "--index-batch-bytes", "0"],
        vec!["serve", "--index-batch-bytes", "4194305"],
        vec!["serve", "--index-batch-bytes", "invalid"],
        vec!["serve", "--index-catch-up", "invalid"],
        vec!["serve", "--index-catch-up"],
        vec!["serve", "--http-slots", "0"],
        vec!["serve", "--decode-slots", "0"],
        vec!["serve", "--apm-flush-ms", "10"],
    ] {
        assert_json_error(
            command(&dir, 8080).args(args).output().unwrap(),
            2,
            "invalid_arguments",
        );
        assert!(!dir.exists());
    }
    let help = command(&dir, 8080).arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(help.stderr.is_empty());
    assert!(String::from_utf8(help.stdout).unwrap().contains("Usage:"));
    assert!(!dir.exists());

    Store::open(&dir).unwrap();
    assert_json_error(
        command(&dir, 8080)
            .args(["event", "missing"])
            .output()
            .unwrap(),
        1,
        "event_not_found",
    );
    std::fs::write(dir.join("oxiscope.sqlite"), b"invalid database").unwrap();
    assert_json_error(
        command(&dir, 8080).arg("issues").output().unwrap(),
        1,
        "operation_failed",
    );
}

#[test]
fn implicit_and_explicit_serve_validate_environment_before_initializing_storage() {
    let parent = tempfile::tempdir().unwrap();
    let dir = parent.path().join("missing");
    for args in [vec![], vec!["serve"]] {
        for (key, value) in [
            ("OXISCOPE_INDEX_BATCH_BYTES", "0"),
            ("OXISCOPE_INDEX_BATCH_BYTES", "4194305"),
            ("OXISCOPE_INDEX_BATCH_BYTES", "invalid"),
            ("OXISCOPE_INDEX_DELAY_MS", "0"),
            ("OXISCOPE_QUEUE_MAX_BYTES", "0"),
            ("OXISCOPE_INDEX_CATCH_UP", "invalid"),
        ] {
            assert_json_error(
                command(&dir, 8080)
                    .args(&args)
                    .env(key, value)
                    .output()
                    .unwrap(),
                2,
                "invalid_arguments",
            );
            assert!(!dir.exists());
        }
    }
}

#[test]
fn catch_up_boolean_environment_and_cli_override_are_accepted() {
    let parent = tempfile::tempdir().unwrap();
    let blocked = parent.path().join("not-a-directory");
    std::fs::write(&blocked, b"block storage creation").unwrap();
    // Accepted options reach storage initialization; invalid options exit with code 2 instead.
    for value in ["true", "false"] {
        for args in [vec![], vec!["serve"]] {
            assert_json_error(
                command(&blocked, 8080)
                    .args(args)
                    .env("OXISCOPE_INDEX_CATCH_UP", value)
                    .output()
                    .unwrap(),
                1,
                "operation_failed",
            );
        }
        assert_json_error(
            command(&blocked, 8080)
                .args(["serve", "--index-catch-up", value])
                .env("OXISCOPE_INDEX_CATCH_UP", "invalid")
                .output()
                .unwrap(),
            1,
            "operation_failed",
        );
    }
}

#[test]
fn cli_issue_pages_follow_next_offset_without_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path()).unwrap();
    store
        .ingest(vec![
            json!({"message":"first"}),
            json!({"message":"second"}),
        ])
        .unwrap();
    let expected = store.issues(100, 0).unwrap();
    let page = |offset: &str| {
        let output = command(dir.path(), 8080)
            .args(["issues", "--limit", "1", "--offset", offset])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let first = page("0");
    assert_eq!(first["next_offset"], 1);
    assert_eq!(first["items"][0], expected["items"][0]);
    let second = page(&first["next_offset"].to_string());
    assert!(second["next_offset"].is_null());
    assert_eq!(second["items"][0], expected["items"][1]);
    let empty = page("1000000");
    assert_eq!(empty["items"], json!([]));
    assert!(empty["next_offset"].is_null());
}

struct Running(Child);
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn serve_readiness_exclusive_lock_and_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut server = Running(
        command(dir.path(), port)
            // Global CLI values override invalid environment values in implicit serve.
            .env("PORT", "invalid")
            .env("OXISCOPE_HOST", "invalid")
            .env("OXISCOPE_INDEX_BATCH_BYTES", "1")
            .env("OXISCOPE_INDEX_CATCH_UP", "true")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut ready = false;
    for _ in 0..100 {
        if command(dir.path(), port)
            .arg("healthcheck")
            .output()
            .unwrap()
            .status
            .success()
        {
            ready = true;
            break;
        }
        assert!(server.0.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(ready, "server never ready");
    assert!(
        !command(dir.path(), port)
            .arg("serve")
            .output()
            .unwrap()
            .status
            .success(),
        "second server must reject shared data directory"
    );

    // Remote mode on `oxiscope` binary against the live HTTP server
    let cfg: Value = serde_json::from_slice(
        &command(dir.path(), port)
            .arg("config")
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    let api_token = cfg["api_token"].as_str().unwrap();
    let remote_url = format!("http://127.0.0.1:{port}");
    let send_res = Command::new(env!("CARGO_BIN_EXE_oxiscope"))
        .env("OXISCOPE_CONFIG_DIR", dir.path())
        .args([
            "--url",
            &remote_url,
            "--token",
            api_token,
            "logs",
            "send",
            "ERROR live server remote log probe",
            "--service",
            "cli-remote",
        ])
        .output()
        .unwrap();
    assert!(send_res.status.success());
    let diag_res = Command::new(env!("CARGO_BIN_EXE_oxiscope"))
        .env("OXISCOPE_CONFIG_DIR", dir.path())
        .args(["--url", &remote_url, "--token", api_token, "diagnose"])
        .output()
        .unwrap();
    assert!(diag_res.status.success());
    let diag_v: Value = serde_json::from_slice(&diag_res.stdout).unwrap();
    assert_eq!(diag_v["metrics"]["logs"]["error_logs"], 1);

    let upd_res = Command::new(env!("CARGO_BIN_EXE_oxiscope"))
        .env("OXISCOPE_CONFIG_DIR", dir.path())
        .args([
            "--url",
            &remote_url,
            "--token",
            api_token,
            "project-update",
            "1",
            "--endpoint-naming",
            "route",
        ])
        .output()
        .unwrap();
    assert!(upd_res.status.success());
    let upd_v: Value = serde_json::from_slice(&upd_res.stdout).unwrap();
    assert_eq!(upd_v["project"]["endpoint_naming"], "route");
    #[cfg(unix)]
    {
        assert!(
            Command::new("kill")
                .args(["-TERM", &server.0.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        for _ in 0..100 {
            if let Some(status) = server.0.try_wait().unwrap() {
                assert!(status.success());
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("graceful shutdown timed out");
    }
}
