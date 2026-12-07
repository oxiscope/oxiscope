use anyhow::{Context, Result, ensure};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    process::{Child, Command},
    time::{sleep, timeout},
};

fn command(program: impl AsRef<std::ffi::OsStr>, cwd: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.current_dir(cwd).kill_on_drop(true);
    cmd
}

async fn output(cmd: &mut Command, input: Option<String>) -> Result<Vec<u8>> {
    process_output(cmd, input, false).await
}

async fn process_output(
    cmd: &mut Command,
    input: Option<String>,
    expect_failure: bool,
) -> Result<Vec<u8>> {
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    if input.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut child = cmd.spawn().context("start child command")?;
    if let Some(input) = input {
        child
            .stdin
            .take()
            .context("child stdin")?
            .write_all(input.as_bytes())
            .await?;
    }
    let result = timeout(Duration::from_secs(120), child.wait_with_output())
        .await
        .context("child command timed out")??;
    // Never print SDK diagnostics: they may contain the DSN or API token.
    ensure!(
        result.status.success() != expect_failure,
        "child command failed; diagnostics withheld to protect credentials"
    );
    Ok(result.stdout)
}

async fn build(cmd: &mut Command) -> Result<()> {
    let status = timeout(Duration::from_secs(600), cmd.status())
        .await
        .context("build/install timed out")??;
    ensure!(status.success(), "build/install failed");
    Ok(())
}

fn executable(name: &str) -> String {
    format!("{name}{}", std::env::consts::EXE_SUFFIX)
}

pub async fn run(root: &Path, install: bool, skip_browser: bool, path: PathBuf) -> Result<()> {
    let mut report = json!({"schema_version":1,"started_at":chrono::Utc::now().to_rfc3339(),"status":"running","results":[],"checks":[]});
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let result = exercise(root, install, skip_browser, &mut report).await;
    report["status"] = json!(if result.is_ok() { "pass" } else { "fail" });
    if result.is_err() {
        report["error"] = json!("harness_failed");
    }
    std::fs::write(&path, serde_json::to_string_pretty(&report)? + "\n")?;
    println!("Report: {}", path.display());
    result
}

struct Local {
    binary: PathBuf,
    data: PathBuf,
    root: PathBuf,
    base: String,
    port: u16,
    client: Client,
    token: String,
}
impl Local {
    fn cmd(&self, task: &str) -> Command {
        let mut cmd = command(&self.binary, &self.root);
        cmd.arg("--data-dir").arg(&self.data).args([
            "--host",
            "127.0.0.1",
            "--port",
            &self.port.to_string(),
            "--base-url",
            &self.base,
            task,
        ]);
        cmd
    }
    async fn get(&self, path: &str) -> Result<Value> {
        Ok(self
            .client
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
    async fn wait_for_indexing(&self) -> Result<()> {
        timeout(Duration::from_secs(15), async {
            loop {
                let stats = self.get("/api/v1/queue").await?;
                let pending = stats["pending_events"]
                    .as_u64()
                    .context("queue status missing pending_events")?;
                if pending == 0 {
                    return Ok::<_, anyhow::Error>(());
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .context("durably received SDK events did not finish indexing")?
    }
    async fn start(&self) -> Result<Child> {
        let mut child = self
            .cmd("serve")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        timeout(Duration::from_secs(10), async {
            loop {
                ensure!(child.try_wait()?.is_none(), "server exited during startup");
                if self.get("/health/ready").await.is_ok() {
                    return Ok::<_, anyhow::Error>(());
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .context("server startup timeout")??;
        Ok(child)
    }
}

async fn exercise(
    root: &Path,
    install: bool,
    skip_browser: bool,
    report: &mut Value,
) -> Result<()> {
    let ts = root.join("tests/sdk/typescript");
    let rust = root.join("tests/sdk/rust");
    build(
        command("cargo", root)
            .env("CARGO_TARGET_DIR", root.join("target"))
            .args(["build", "--locked", "-p", "oxiscope"]),
    )
    .await?;
    build(
        command("cargo", root)
            .env("CARGO_TARGET_DIR", rust.join("target"))
            .args(["build", "--locked", "--manifest-path"])
            .arg(rust.join("Cargo.toml")),
    )
    .await?;
    if install {
        let npm = if cfg!(windows) { "npm.cmd" } else { "npm" };
        build(command(npm, &ts).args(["ci", "--no-audit", "--no-fund"])).await?;
        if !skip_browser {
            build(command("node", &ts).args([
                "node_modules/playwright/cli.js",
                "install",
                "chromium",
            ]))
            .await?;
        }
    }
    let tmp = tempfile::Builder::new().prefix("oxiscope-sdk-").tempdir()?;
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    let mut local = Local {
        binary: root.join("target/debug").join(executable("oxiscope")),
        data: tmp.path().join("data"),
        root: root.to_owned(),
        base: format!("http://127.0.0.1:{port}"),
        port,
        client: Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()?,
        token: String::new(),
    };
    let cfg: Value = serde_json::from_slice(&output(&mut local.cmd("config"), None).await?)?;
    local.token = string(&cfg, "api_token")?.to_owned();
    let dsn = string(&cfg, "dsn")?;
    let mut server = local.start().await?;
    // Child kill_on_drop handles failures; explicit kill+wait reaps on success.
    let result = async {
        let status = local.client.get(format!("{}/api/v1/issues",local.base)).send().await?.status();
        ensure!(status==StatusCode::UNAUTHORIZED,"unauthenticated read allowed");
        check(report,"private_reads_require_api_token");
        let mut fixtures = vec![command("node",&ts)];
        fixtures[0].args(["--import","tsx","node.ts"]);
        if skip_browser { report["results"].as_array_mut().unwrap().push(json!({"sdk":"typescript-browser","status":"skipped"})); }
        else { let mut cmd = command("node",&ts);cmd.args(["--import","tsx","browser.ts"]);fixtures.push(cmd); }
        fixtures.push(command(rust.join("target/debug").join(executable("oxiscope-sdk-fixture")),root));
        let producers = fixtures.len();
        let mut all_ids = Vec::new();
        for mut fixture in fixtures {
            fixture.env("SENTRY_DSN",dsn);
            let bytes = output(&mut fixture,None).await?;
            let text = std::str::from_utf8(&bytes)?;
            let mut result:Value = serde_json::from_str(text.lines().last().context("missing fixture result")?)?;
            let ids = result["ids"].as_array().context("missing event IDs")?;
            ensure!(ids.len()==3,"fixture must emit three events");
            let unique: HashSet<_> = ids.iter().filter_map(Value::as_str).collect();
            ensure!(unique.len()==3,"fixture event IDs must be distinct strings");
            local.wait_for_indexing().await?;
            for (index,id) in ids.iter().enumerate() {
                let id = id.as_str().context("invalid event ID")?;
                let event = local.get(&format!("/api/v1/events/{id}")).await?;
                validate_event(&event,&result,id,index<2)?;
                all_ids.push(id.to_owned());
            }
            result["status"] = json!("pass");
            println!("PASS {} {}: 3 persisted events",string(&result,"sdk")?,string(&result,"version")?);
            report["results"].as_array_mut().unwrap().push(result);
        }
        let issues = local.get("/api/v1/issues").await?["items"].clone();
        let rows = issues.as_array().context("missing issue list")?;
        ensure!(rows.len()==producers*2,"unexpected grouping cardinality");
        let mut counts = rows.iter().map(|i| i["count"].as_u64().unwrap_or(0)).collect::<Vec<_>>();counts.sort();
        ensure!(counts==[vec![1;producers],vec![2;producers]].concat(),"incorrect issue counts");
        check(report,"custom_fingerprint_grouping");
        check(report,"durable_queue_drains_before_queries");
        let cli:Value = serde_json::from_slice(&output(&mut local.cmd("issues"),None).await?)?;
        ensure!(cli["items"]==issues,"CLI and HTTP disagree");
        let requests = [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"sdk-harness","version":"1"}}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_issue_context","arguments":{"issue_id":rows[0]["id"]}}}),
            json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"get_ingestion_status","arguments":{}}}),
        ];
        let input = requests.iter().map(|r| format!("{r}\n")).collect::<String>();
        let bytes = output(&mut local.cmd("mcp"),Some(input)).await?;
        let replies = std::str::from_utf8(&bytes)?.lines().map(serde_json::from_str::<Value>).collect::<Result<Vec<_>,_>>()?;
        ensure!(replies.len()==4,"incorrect MCP response count");
        let reply_for = |id: u64| -> Result<&Value> {
            replies
                .iter()
                .find(|r| r["id"].as_u64() == Some(id))
                .with_context(|| format!("missing MCP reply for id {id}"))
        };
        ensure!(
            reply_for(2)?["result"]["tools"]
                .as_array()
                .is_some_and(|a| a.len() == 18
                    && a.iter().any(|t| t["name"] == "list_endpoints")
                    && a.iter().any(|t| t["name"] == "diagnose")
                    && a.iter().any(|t| t["name"] == "query_logs")
                    && a.iter().any(|t| t["name"] == "list_deploys")
                    && a.iter().any(|t| t["name"] == "get_latency_trends")),
            "incorrect MCP tool list"
        );
        let context:Value = serde_json::from_str(reply_for(3)?["result"]["content"][0]["text"].as_str().context("missing MCP context")?)?;
        let context_event_id = context["event"]["data"]["event_id"]
            .as_str()
            .or_else(|| context["event"]["event_id"].as_str());
        ensure!(
            context["issue"]["id"] == rows[0]["id"]
                && context_event_id == rows[0]["latest_event_id"].as_str(),
            "MCP context mismatch: got issue={} event={:?}, expected issue={} event={}",
            context["issue"]["id"],
            context_event_id,
            rows[0]["id"],
            rows[0]["latest_event_id"]
        );
        let queue:Value = serde_json::from_str(reply_for(4)?["result"]["content"][0]["text"].as_str().context("missing MCP ingestion status")?)?;
        ensure!(queue["pending_events"] == 0 && queue["indexed_events"] == producers * 3,"MCP ingestion status mismatch");
        check(report,"mcp_reports_ingestion_progress");
        check(report,"cli_and_mcp_investigation");

        server.kill().await?;
        server = local.start().await?;
        for id in all_ids { ensure!(local.get(&format!("/api/v1/events/{id}")).await?["event_id"]==id,"event missing after crash"); }
        ensure!(local.get("/api/v1/issues").await?["items"]==issues,"issue counts changed after crash");
check(report,"acknowledged_events_survive_process_kill_and_restart");
failure_scenarios(root, &ts, &rust, &local, dsn, report).await?;
        Ok(())
    }.await;
    server
        .kill()
        .await
        .context("stop and reap harness server")?;
    result
}

async fn failure_scenarios(
    root: &Path,
    ts: &Path,
    rust: &Path,
    local: &Local,
    dsn: &str,
    report: &mut Value,
) -> Result<()> {
    report["failure_scenarios"] = json!([]);
    for scenario in ["uncaught-exception", "unhandled-rejection", "panic"] {
        let mut cmd = if scenario == "panic" {
            command(
                rust.join("target/debug")
                    .join(executable("oxiscope-sdk-fixture")),
                root,
            )
        } else {
            let mut cmd = command("node", ts);
            cmd.args(["--import", "tsx", "failures.ts"]);
            cmd
        };
        cmd.env("SENTRY_DSN", dsn).env("HARNESS_SCENARIO", scenario);
        let bytes = process_output(&mut cmd, None, true).await?;
        let mut result = fixture_result(&bytes)?;
        let id = string(&result, "id")?;
        // Process exit drains the SDK transport; server indexing may complete later.
        local.wait_for_indexing().await?;
        let event = local.get(&format!("/api/v1/events/{id}")).await?;
        ensure!(event["event_id"] == id, "crash event ID mismatch");
        ensure!(
            event["tags"]["harness_scenario"] == scenario,
            "crash scenario tag mismatch"
        );
        ensure!(
            event["sdk"]["version"] == result["version"],
            "crash SDK version mismatch"
        );
        let exceptions = values(&event["exception"]);
        ensure!(!exceptions.is_empty(), "crash exception missing");
        ensure!(
            exceptions
                .iter()
                .any(|e| e["mechanism"]["handled"] == false),
            "crash must be marked unhandled"
        );
        ensure!(
            exceptions.iter().any(has_frames) || values(&event["threads"]).iter().any(has_frames),
            "crash stack missing"
        );
        result["status"] = json!("pass");
        result["persisted_after_process_exit"] = json!(true);
        report["failure_scenarios"]
            .as_array_mut()
            .unwrap()
            .push(result);
        println!("PASS {scenario}: persisted after SDK process exit");
    }
    let bytes = output(
        command("node", ts)
            .args(["--import", "tsx", "failures.ts"])
            .env("HARNESS_SCENARIO", "transport-failures"),
        None,
    )
    .await?;
    let mut result = fixture_result(&bytes)?;
    ensure!(
        result["disconnect"]["immediate_retry_observed"] == false
            && result["rate_limit"]["subsequent_event_suppressed"] == true,
        "unexpected SDK transport behavior"
    );
    result["status"] = json!("pass");
    report["failure_scenarios"]
        .as_array_mut()
        .unwrap()
        .push(result);
    check(report, "crash_handlers_deliver_before_process_exit");
    check(report, "node_transport_disconnect_and_retry_after");
    println!("PASS Node transport failures: disconnect and Retry-After suppression");
    Ok(())
}

fn fixture_result(bytes: &[u8]) -> Result<Value> {
    serde_json::from_str(
        std::str::from_utf8(bytes)?
            .lines()
            .last()
            .context("missing fixture result")?,
    )
    .context("invalid fixture JSON")
}

fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v[key].as_str().context("missing string field")
}
fn check(report: &mut Value, name: &str) {
    report["checks"].as_array_mut().unwrap().push(json!(name));
}
fn values(v: &Value) -> &[Value] {
    v.as_array()
        .or_else(|| v["values"].as_array())
        .map(Vec::as_slice)
        .unwrap_or(&[])
}
fn has_frames(v: &Value) -> bool {
    v["stacktrace"]["frames"]
        .as_array()
        .is_some_and(|a| !a.is_empty())
}
fn validate_event(event: &Value, fixture: &Value, id: &str, exception: bool) -> Result<()> {
    ensure!(event["event_id"] == id, "event ID mismatch");
    ensure!(
        event["tags"]["harness"] == fixture["sdk"],
        "SDK tag mismatch"
    );
    ensure!(
        event["release"] == "sdk-harness@1" && event["environment"] == "test",
        "release/environment mismatch"
    );
    ensure!(
        event["contexts"]["harness"]["unicode"] == "部署測試",
        "Unicode context missing"
    );
    ensure!(
        values(&event["breadcrumbs"])
            .iter()
            .any(|b| b["message"] == "before capture"),
        "breadcrumb missing"
    );
    ensure!(
        event["sdk"]["version"] == fixture["version"],
        "SDK version mismatch"
    );
    if exception {
        let exceptions = values(&event["exception"]);
        ensure!(!exceptions.is_empty(), "exception missing");
        ensure!(
            exceptions.iter().any(has_frames)
                || has_frames(event)
                || values(&event["threads"]).iter().any(has_frames),
            "stack trace missing"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_both_breadcrumb_shapes_and_thread_backtraces() {
        let fixture = json!({"sdk":"rust","version":"test"});
        let mut event = json!({"event_id":"id","tags":{"harness":"rust"},"release":"sdk-harness@1","environment":"test","contexts":{"harness":{"unicode":"部署測試"}},"sdk":{"version":"test"},"breadcrumbs":[{"message":"before capture"}],"exception":{"values":[{"type":"Error"}]},"threads":{"values":[{"stacktrace":{"frames":[{"function":"run"}]}}]}});
        assert!(validate_event(&event, &fixture, "id", true).is_ok());
        event["breadcrumbs"] = json!({"values":event["breadcrumbs"]});
        assert!(validate_event(&event, &fixture, "id", true).is_ok());
        event["threads"] = json!({});
        assert!(validate_event(&event, &fixture, "id", true).is_err());
        assert!(validate_event(&event, &fixture, "wrong", false).is_err());
    }
    #[tokio::test]
    async fn failure_still_writes_machine_readable_report() {
        let dir = tempfile::tempdir().unwrap();
        let report = dir.path().join("report.json");
        assert!(run(dir.path(), false, true, report.clone()).await.is_err());
        let report: Value = serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
        assert_eq!(report["status"], "fail");
        assert_eq!(report["error"], "harness_failed");
    }
}
