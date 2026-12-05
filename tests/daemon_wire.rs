#[path = "fixtures/board.rs"]
mod board;
#[path = "fixtures/creation.rs"]
mod creation;
#[path = "fixtures/worktree_lifecycle.rs"]
mod lifecycle;
#[path = "fixtures/peer.rs"]
mod peer;
#[path = "fixtures/rolling.rs"]
mod rolling;
#[path = "fixtures/status.rs"]
mod status;
#[path = "fixtures/teardown.rs"]
mod teardown;
#[path = "fixtures/wire.rs"]
mod wire;

use acpee::adapters::stdio_shim::{fetch_daemon_status, probe_existing_daemon};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::{Child, Command};
use wire::McpClient;

const BINARY: &str = env!("CARGO_BIN_EXE_acpee");

struct Fixture {
    root: tempfile::TempDir,
    env_path: std::ffi::OsString,
}

impl Fixture {
    fn new() -> Result<Self> {
        Self::at(tempfile::tempdir()?)
    }

    fn at(root: tempfile::TempDir) -> Result<Self> {
        let bin = root.path().join("bin");
        std::fs::create_dir(&bin)?;
        std::fs::copy(
            std::env::current_exe()?,
            bin.join(format!("grok{}", std::env::consts::EXE_SUFFIX)),
        )?;
        std::fs::hard_link(
            bin.join(format!("grok{}", std::env::consts::EXE_SUFFIX)),
            bin.join(format!("claude-agent-acp{}", std::env::consts::EXE_SUFFIX)),
        )?;
        let path = std::env::var_os("PATH").unwrap_or_default();
        let env_path =
            std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&path)))?;
        Ok(Self { root, env_path })
    }

    fn state(&self) -> PathBuf {
        self.root.path().join("state")
    }

    async fn daemon(&self) -> Result<Child> {
        self.daemon_with_timeout(300).await
    }
    async fn daemon_with_timeout(&self, seconds: u32) -> Result<Child> {
        self.daemon_with_copy_policy(seconds, false).await
    }
    async fn daemon_with_copy_policy(&self, seconds: u32, allow_copy: bool) -> Result<Child> {
        std::fs::create_dir_all(self.state())?;
        let child = Command::new(BINARY)
            .arg("--state-dir")
            .arg(self.state())
            .args(["daemon", "run", "--background", "--bind", "127.0.0.1:0"])
            .env("ACPEE_TRASH_DIR", self.root.path().join("trash"))
            .env(
                "ACPEE_SEED_ALLOW_FULL_COPY",
                if allow_copy { "1" } else { "0" },
            )
            .env("ACPEE_GIT_SLOW_TIMEOUT_SECS", seconds.to_string())
            .env("RUST_LOG", "acpee=info")
            .env("PATH", &self.env_path)
            .env("ACPEE_FIXTURE_SECRET", "must be scrubbed")
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(info) = probe_existing_daemon(&self.state()).await
                    && Some(info.pid) == child.id()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .context("daemon discovery")?;
        Ok(child)
    }

    fn coordinator(&self) -> Result<McpClient> {
        let mut cmd = Command::new(BINARY);
        cmd.arg("--state-dir").arg(self.state()).arg("stdio");
        McpClient::spawn(cmd)
    }
}

async fn wait(client: &mut McpClient) -> Result<Value> {
    client
        .call(
            "await_events",
            json!({"wake_on":"interrupt_or_all_done","timeout_secs":10}),
        )
        .await
}

fn agent_card<'a>(snapshot: &'a Value, agent: &Value) -> Result<&'a Value> {
    snapshot["agents"]
        .as_array()
        .context("missing agents")?
        .iter()
        .find(|card| card["id"] == *agent)
        .context("missing agent card")
}

async fn exercise_session(fixture: &Fixture, client: &mut McpClient, repo: &Path) -> Result<Value> {
    let item = json!({"name":"builder","profile":"grok","role":"builder","workspace_mode":"shared","repo_root":repo});
    let mut broken = item.clone();
    broken["role"] = json!("advisor");
    broken["model"] = json!("unsupported");
    let results = client
        .call("spawn_agents", json!({"agents":[item,broken]}))
        .await?;
    let id = results[0]["agent_id"].clone();
    ensure!(
        id.is_string() && results[0]["acp_session_id"] == "fixture-session",
        "spawn failed: {results}"
    );
    let error = results[1]["error"]
        .as_str()
        .context("missing batch failure")?;
    ensure!(
        error.contains("unsupported fixture model") && error.contains("fixture initialized"),
        "{error}"
    );

    let status = fetch_daemon_status(&fixture.state()).await?;
    let card = agent_card(&status, &id)?;
    ensure!(card.get("model") == Some(&Value::Null) && card.get("effort") == Some(&Value::Null));
    client
        .call(
            "steer_or_cancel",
            json!({"agent_id":id,"op":"switch_model","value":"legacy-test"}),
        )
        .await?;
    let rejected = client.request("tools/call", json!({"name":"steer_or_cancel","arguments":{"agent_id":id,"op":"switch_model","value":"rejected"}})).await?;
    ensure!(rejected["isError"] == true);
    let assignment = client
        .call("create_work_item", json!({"title":"Build and verify"}))
        .await?;
    let work_item = &assignment["work_item_id"];
    client
        .call(
            "dispatch_prompts",
            json!({"items":[{"agent_id":id,"prompt":"build","work_item_id":work_item}]}),
        )
        .await?;
    let snapshot = wait(client).await?;
    ensure!(agent_card(&snapshot, &id)?["model"] == "legacy-test");
    let permission = &snapshot["pending_interrupts"][0];
    ensure!(
        permission["kind"]["command_line"] == "cargo test",
        "expected test permission: {snapshot}"
    );
    ensure!(snapshot["agents"][0]["current_tool_title"] == "Checking build");
    let inspection = client
        .call(
            "inspect_agent",
            json!({"agent_id":id,"include_files":false}),
        )
        .await?;
    ensure!(
        inspection["activity"]["current_tool_title"] == "Checking build"
            && inspection["pending_interrupt"]["id"] == permission["id"],
        "{inspection}"
    );
    let transcript = inspection["transcript_tail"]
        .as_array()
        .context("missing transcript")?;
    ensure!(transcript.iter().any(|entry| {
        entry["text"]
            .as_str()
            .is_some_and(|text| text.starts_with("Starting build"))
    }));
    ensure!(transcript.iter().all(|entry| entry["kind"] != "stderr"));
    let invalid = client
        .request(
            "tools/call",
            json!({"name":"resolve_interrupt","arguments":{
                "interrupt_id":permission["id"], "action":"select_option", "option_id":"unknown"
            }}),
        )
        .await;
    ensure!(invalid.is_err() || invalid.is_ok_and(|value| value["isError"] == true));
    client
        .call(
            "resolve_interrupt",
            json!({"interrupt_id":permission["id"],"action":"select_option","option_id":"always"}),
        )
        .await?;

    let snapshot = wait(client).await?;
    let permission = &snapshot["agents"][0]["pending_interrupt"];
    ensure!(
        permission["kind"]["command_line"] == "git push",
        "{snapshot}"
    );
    client
        .call(
            "resolve_interrupt",
            json!({"interrupt_id":permission["id"],"action":"allow_once"}),
        )
        .await?;
    let snapshot = wait(client).await?;
    ensure!(
        snapshot["pending_interrupts"][0]["kind"]["question"] == "Which format?",
        "{snapshot}"
    );
    client.call("resolve_interrupt", json!({"interrupt_id":snapshot["pending_interrupts"][0]["id"],"action":"answer","answer":"JSON"})).await?;
    let question = wait(client).await?;
    let interrupt = &question["pending_interrupts"][0];
    let resumed = client
        .call(
            "await_events",
            json!({
                "agent_ids":[id], "compact":true, "since_seq":question["seq"],
                "wake_on":"interrupt_or_any_done", "timeout_secs":1
            }),
        )
        .await?;
    ensure!(
        resumed["timed_out"] == false && resumed["pending_interrupts"][0]["id"] == interrupt["id"]
    );
    let detail = client
        .call("get_work_item", json!({"work_item_id":work_item}))
        .await?;
    ensure!(detail["pending_interrupts"][0]["id"] == interrupt["id"]);
    ensure!(
        interrupt["kind"]["choices"] == json!(["Unit", "Integration", "Both"])
            && interrupt["kind"]["context"] == "Choose test coverage."
    );
    client
        .call(
            "resolve_interrupt",
            json!({"interrupt_id":interrupt["id"], "action":"answer","answer":"Both"}),
        )
        .await?;
    let snapshot = wait(client).await?;
    ensure!(
        snapshot["tasks"][0]["outcome"]["assistant_text"] == "finished turn 1",
        "{snapshot}"
    );
    let detail = client
        .call("get_work_item", json!({"work_item_id":work_item}))
        .await?;
    ensure!(detail["turns"][0]["verdict"] == "approved");
    let full = client
        .call(
            "get_work_item_turn",
            json!({"work_item_id":work_item,"task_id":detail["turns"][0]["task_id"]}),
        )
        .await?;
    ensure!(full["task"]["outcome"] == snapshot["tasks"][0]["outcome"]);
    ensure!(
        snapshot["tasks"][0]["outcome"]["structured_report"]["metadata"]
            == json!({"checks":[true,3,{"label":"local"}]}),
        "{snapshot}"
    );
    ensure!(snapshot["tasks"][0].get("prompt").is_none());
    ensure!(snapshot["tasks"][0]["prompt_preview"] == "build");

    let idle = client
        .call(
            "await_events",
            json!({"wake_on":"any_event","timeout_secs":1,"since_seq":snapshot["seq"]}),
        )
        .await?;
    ensure!(idle["timed_out"] == true);
    let next = client
        .call("await_events", json!({"timeout_secs":1}))
        .await?;
    ensure!(
        next["timed_out"] == true,
        "idle workers must not short-circuit the default wait"
    );

    client
        .call(
            "dispatch_prompts",
            json!({"items":[{"agent_id":id,"prompt":"progress"}]}),
        )
        .await?;
    let cursor = fetch_daemon_status(&fixture.state()).await?["seq"].clone();
    let progress = client
        .call(
            "await_events",
            json!({"wake_on":"any_activity","timeout_secs":4,"since_seq":cursor}),
        )
        .await?;
    ensure!(
        progress["agents"][0]["last_thought"] == "Making progress"
            && progress["agents"][0]["status"] == "running_turn",
        "{progress}"
    );
    let done = wait(client).await?;
    ensure!(done["agents"][0]["last_assistant_line"] == "finished turn 2");
    let inspection = client
        .call(
            "inspect_agent",
            json!({"agent_id":id,"include_files":false}),
        )
        .await?;
    ensure!(inspection["tasks"][0]["prompt"] == "progress");
    ensure!(
        inspection["stderr_tail"]
            .as_str()
            .is_some_and(|s| s.len() <= 8192 && s.contains("end of noisy stderr"))
    );
    client
        .call(
            "dispatch_prompts",
            json!({"items":[{"agent_id":id,"prompt":"cancel"}]}),
        )
        .await?;
    ensure!(wait(client).await?["pending_interrupts"][0]["kind"]["command_line"] == "cargo check");
    client
        .call("steer_or_cancel", json!({"agent_id":id,"op":"cancel_turn"}))
        .await?;
    let cancelled = wait(client).await?;
    ensure!(
        cancelled["pending_interrupts"]
            .as_array()
            .is_some_and(Vec::is_empty)
    );
    ensure!(
        cancelled["tasks"][0]["status"] == "cancelled"
            && cancelled["agents"][0]["status"] == "idle",
        "{cancelled}"
    );
    Ok(id)
}

async fn verify_auth(fixture: &Fixture) -> Result<()> {
    use bytes::Bytes;
    use http_body_util::Full;
    let info = probe_existing_daemon(&fixture.state())
        .await
        .context("missing discovery")?;
    for (method, path) in [("GET", "/v1/status"), ("POST", "/mcp/coordinator")] {
        let socket = tokio::net::TcpStream::connect(info.bind).await?;
        let (mut client, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket)).await?;
        tokio::spawn(connection);
        let response = client
            .send_request(
                http::Request::builder()
                    .method(method)
                    .uri(path)
                    .header("Host", info.bind.to_string())
                    .header("Authorization", "Bearer invalid")
                    .body(Full::new(Bytes::new()))?,
            )
            .await?;
        ensure!(response.status() == http::StatusCode::UNAUTHORIZED);
    }
    let mut cmd = Command::new(BINARY);
    cmd.arg("worker-stdio")
        .env("ACPEE_DAEMON_URL", info.base_url)
        .env("ACPEE_WORKER_TOKEN", info.coordinator_token.expose_secret());
    let response = McpClient::spawn(cmd)?
        .request(
            "tools/call",
            json!({"name":"ask_coordinator","arguments":{"question":"wrong token"}}),
        )
        .await?;
    ensure!(
        response["isError"] == true,
        "coordinator token was accepted on worker endpoint"
    );
    Ok(())
}

async fn verify_rejected_stdio_notification(fixture: &Fixture) -> Result<()> {
    let mut client = fixture.coordinator()?;
    client.request("server/discover", json!({})).await?;
    client.request("tools/list", json!({})).await?;
    client
        .notify("notifications/roots/list_changed", json!({}))
        .await?;
    ensure!(client.call("list_profiles", json!({})).await?.is_array());

    Ok(())
}

async fn verify_legacy_stdio_session(fixture: &Fixture) -> Result<()> {
    let mut client = fixture.coordinator()?;
    let initialized = client
        .request_with_params(
            "initialize",
            json!({
                "protocolVersion":"2025-11-25","capabilities":{"roots":{"listChanged":true}},
                "clientInfo":{"name":"legacy-fixture","version":"1"}
            }),
        )
        .await?;
    ensure!(initialized["protocolVersion"] == "2025-11-25");
    client
        .notify("notifications/initialized", json!({}))
        .await?;
    client
        .notify("notifications/roots/list_changed", json!({}))
        .await?;
    let listed = client.request_with_params("tools/list", json!({})).await?;
    ensure!(
        listed["tools"]
            .as_array()
            .is_some_and(|tools| !tools.is_empty())
    );
    Ok(())
}

async fn verify_profile_options(
    fixture: &Fixture,
    client: &mut McpClient,
    repo: &Path,
) -> Result<()> {
    let inventory = client.call("list_profiles", json!({})).await?;
    ensure!(
        inventory.as_array().is_some_and(
            |rows| rows.len() == 7 && rows.iter().all(|row| row.get("options").is_none())
        )
    );
    let defaults = client
        .call(
            "list_profiles",
            json!({"profile":"claude","repo_root":repo}),
        )
        .await?;
    let options = &defaults[0]["options"];
    ensure!(options["model"]["choices"][1] == json!({"value":"opus-test","name":"Opus 5.5"}));
    ensure!(options["effort"]["choices"] == json!([{"value":"high","name":"High"}]));
    let selected = client
        .call(
            "list_profiles",
            json!({"profile":"claude","model":"Opus 5.5","repo_root":repo}),
        )
        .await?;
    ensure!(selected[0]["options"]["model"]["current"] == "opus-test");
    ensure!(selected[0]["options"]["effort"]["choices"][1]["value"] == "xhigh");
    let fallback = client
        .call("list_profiles", json!({"profile":"grok"}))
        .await?;
    ensure!(fallback[0]["options"] == json!({"model":null,"effort":null}));
    let status = fetch_daemon_status(&fixture.state()).await?;
    ensure!(
        status["agents"] == json!([]) && status["tasks"] == json!([]),
        "discovery registered a worker: {status}"
    );
    Ok(())
}

async fn verify_detached_startup_failure() -> Result<()> {
    let dir = tempfile::tempdir()?;
    std::fs::create_dir(dir.path().join("acpee.db"))?;
    let result = Command::new(BINARY)
        .arg("--state-dir")
        .arg(dir.path())
        .arg("stdio")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await?;
    ensure!(!result.status.success());
    let log_path = dir.path().join("daemon.log");
    let message = String::from_utf8(result.stderr)?;
    ensure!(
        message.contains("exited with") && message.contains(log_path.to_string_lossy().as_ref()),
        "{message}"
    );
    ensure!(std::fs::read_to_string(&log_path)?.contains("Daemon exited:"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(std::fs::metadata(log_path)?.permissions().mode() & 0o777 == 0o600);
    }
    Ok(())
}

async fn daemon_wire() -> Result<()> {
    verify_detached_startup_failure().await?;
    let fixture = Fixture::new()?;
    let repo = fixture.root.path().join("repo");
    std::fs::create_dir(&repo)?;
    let mut daemon = fixture.daemon().await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            std::fs::metadata(fixture.state().join("daemon.json"))?
                .permissions()
                .mode()
                & 0o777
                == 0o600
        );
    }
    ensure!(
        std::fs::read_to_string(fixture.state().join("daemon.log"))?.contains("acpee daemon ready")
    );
    verify_auth(&fixture).await?;
    verify_rejected_stdio_notification(&fixture).await?;
    verify_legacy_stdio_session(&fixture).await?;
    let mut client = fixture.coordinator()?;
    verify_profile_options(&fixture, &mut client, &repo).await?;
    let id = exercise_session(&fixture, &mut client, &repo).await?;
    client.call("dispatch_prompts", json!({"items":[{"agent_id":id,"prompt":"descendant"}],"wait_mode":"until_interrupt_or_done"})).await?;
    let failing = client.call("spawn_agents", json!({"agents":[{"name":"failing worker","profile":"grok","role":"custom","repo_root":repo}]})).await?;
    let bad_id = &failing[0]["agent_id"];
    client
        .call(
            "dispatch_prompts",
            json!({"items":[{"agent_id":bad_id,"prompt":"fail"}]}),
        )
        .await?;
    let error = client
        .call(
            "await_events",
            json!({"wake_on":"interrupt_or_all_done","agent_ids":[bad_id],"timeout_secs":10}),
        )
        .await?;
    ensure!(
        error["tasks"][0]["error_message"]
            .as_str()
            .is_some_and(|s| s.contains("fixture turn failed")),
        "{error}"
    );
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(repo.join("descendant.lock"))?;
    ensure!(
        matches!(lock.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
        "fixture descendant must own its lock"
    );
    client.child.kill().await?;
    daemon.kill().await?;
    let mut restarted = fixture.daemon().await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while lock.try_lock().is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("descendant survived the daemon crash")?;
    let snapshot = fetch_daemon_status(&fixture.state()).await?;
    ensure!(
        snapshot["agents"][0]["id"] == id && snapshot["agents"][0]["status"] == "failed",
        "{snapshot}"
    );
    ensure!(
        agent_card(&snapshot, &id)?["model"] == "legacy-test",
        "lost stored selection on restart"
    );
    let mut coordinator = fixture.coordinator()?;
    let builder = json!({"name":"Opus builder","profile":"claude","role":"builder",
        "workspace_mode":"shared","repo_root":repo,"model":"Opus 5.5","effort":"xhigh"});
    let mut unsupported = builder.clone();
    unsupported["model"] = json!("default");
    let mut ignored = builder.clone();
    ignored["effort"] = json!("max");
    let mut unadvertised = builder.clone();
    unadvertised["profile"] = json!("grok");
    unadvertised
        .as_object_mut()
        .context("expected builder object")?
        .remove("model");
    for request in [&mut unsupported, &mut ignored, &mut unadvertised] {
        request["role"] = json!("advisor");
    }
    let result = coordinator
        .call(
            "spawn_agents",
            json!({"agents":[builder,unsupported,ignored,unadvertised,{"name":"defaults","profile":"claude","role":"advisor","repo_root":repo}]}),
        )
        .await?;
    let agent = result[0]["agent_id"]
        .as_str()
        .with_context(|| format!("Claude fixture handshake: {result}"))?;
    ensure!(
        result[1]["error"]
            .as_str()
            .is_some_and(|e| e.contains("xhigh") && e.contains("high")),
        "{result}"
    );
    ensure!(
        result[2]["error"]
            .as_str()
            .is_some_and(|e| e.contains("max") && e.contains("high")),
        "{result}"
    );
    ensure!(
        result[3]["error"]
            .as_str()
            .is_some_and(|e| e.contains("does not advertise an effort selector")),
        "{result}"
    );
    let status = fetch_daemon_status(&fixture.state()).await?;
    let defaults = agent_card(&status, &result[4]["agent_id"])?;
    ensure!(defaults["model"] == "default" && defaults["effort"] == "high");
    let card = agent_card(&status, &result[0]["agent_id"])?;
    ensure!(card["model"] == "opus-test" && card["effort"] == "xhigh");
    let turns = coordinator
        .call(
            "dispatch_prompts",
            json!({"items":[{"agent_id":agent, "prompt":"check selection"}],
        "wait_mode":"until_interrupt_or_done"}),
        )
        .await?;
    ensure!(turns[0]["status"] == "completed", "{turns}");
    coordinator
        .call(
            "steer_or_cancel",
            json!({"agent_id":agent,"op":"switch_model","value":"default"}),
        )
        .await?;
    let inspected = coordinator
        .call(
            "inspect_agent",
            json!({"agent_id":agent,"include_files":false}),
        )
        .await?;
    ensure!(inspected["agent"]["model"] == "default" && inspected["agent"]["effort"] == "high");
    coordinator.call("dispatch_prompts", json!({"items":[{"agent_id":agent,"prompt":"update selection"}],"wait_mode":"until_interrupt_or_done"})).await?;
    let status = fetch_daemon_status(&fixture.state()).await?;
    let updated = agent_card(&status, &result[0]["agent_id"])?;
    ensure!(updated["model"] == "opus-test" && updated["effort"] == "xhigh");
    coordinator.child.kill().await?;
    restarted.kill().await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().collect();
    if args
        .get(1)
        .is_some_and(|a| a == "--acpee-test-clone-volume")
    {
        let root = tempfile::tempdir_in(args.get(2).context("fixture volume path")?)?;
        return lifecycle::seed_on_volume(Fixture::at(root)?, true).await;
    }
    if args.get(1).is_some_and(|a| a == "--acpee-test-filter") {
        return creation::filter_helper(args[2].to_str().context("phase")?, Path::new(&args[3]));
    }
    match std::env::current_exe()?
        .file_stem()
        .and_then(|name| name.to_str())
    {
        Some("grok") => peer::run(false).await,
        Some("claude-agent-acp") => peer::run(true).await,
        _ => {
            board::exercise()
                .await
                .context("durable board over MCP and CLI")?;
            status::exercise().await.context("status contract")?;
            lifecycle::concurrent_coordinators()
                .await
                .context("concurrent coordinators")?;
            lifecycle::backups().await.context("lifecycle::backups")?;
            lifecycle::branches_and_trash()
                .await
                .context("lifecycle::branches_and_trash")?;
            lifecycle::seeding().await.context("lifecycle::seeding")?;
            teardown::live().await.context("teardown::live")?;
            teardown::offline().await.context("teardown::offline")?;
            teardown::adopted().await.context("teardown::adopted")?;
            rolling::exercise().await.context("rolling::exercise")?;
            creation::exercise().await.context("creation::exercise")?;
            daemon_wire().await
        }
    }
}
