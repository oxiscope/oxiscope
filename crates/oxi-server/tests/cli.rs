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
    let mut child = command(dir.path(), 8080)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"invalid json\n{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let lines: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["error"]["code"], -32700);
    assert!(lines[1]["result"].is_object());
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
            .arg("serve")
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
