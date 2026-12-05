use super::{BINARY, Fixture, McpClient};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use tokio::process::Command;

async fn poll(client: &mut McpClient, cursor: &Value, limit: u32) -> Result<Value> {
    client
        .request(
            "events/poll",
            json!({"name":"acpee.activity", "cursor":cursor, "maxEvents":limit}),
        )
        .await
}

async fn cli(f: &Fixture, args: &[&str]) -> Result<Value> {
    let output = Command::new(BINARY)
        .arg("--state-dir")
        .arg(f.state())
        .arg("work")
        .args(args)
        .output()
        .await?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(serde_json::from_slice(&output.stdout)?)
}

async fn with_tasks(client: &mut McpClient, method: &str, mut params: Value) -> Result<Value> {
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {"extensions":{"io.modelcontextprotocol/tasks":{}}}
    });
    client.request_with_params(method, params).await
}

async fn merge_task(f: &Fixture, client: &mut McpClient, item: &Value) -> Result<Value> {
    let dir = f.root.path().join("repo");
    super::creation::init_repo(&dir).await?;
    let workers = client.call("spawn_agents", json!({
        "agents":[{"name":"Board builder", "profile":"grok", "role":"builder", "repo_root":dir}]
    })).await?;
    let agent = &workers[0]["agent_id"];
    let cwd = workers[0]["cwd"]
        .as_str()
        .context("missing builder worktree")?;
    let turns = client
        .call(
            "dispatch_prompts",
            json!({
                "items":[{"agent_id":agent,"work_item_id":item,"prompt":"Implement"}],
                "wait_mode":"until_interrupt_or_done"
            }),
        )
        .await?;
    ensure!(turns[0]["status"] == "completed" && turns[0]["work_item_id"] == *item);
    std::fs::write(std::path::Path::new(cwd).join("feature"), "verified")?;
    std::fs::write(dir.join("tracked"), "independent edit\n")?;
    super::creation::git(&dir, &["commit", "-qam", "independent edit"]).await?;
    std::fs::write(std::path::Path::new(cwd).join("tracked"), "builder edit\n")?;
    let conflict = client.request("tools/call",json!({
        "name":"merge_worktree",
        "arguments":{"agent_id":agent,"work_item_id":item,"strategy":"merge_no_ff","cleanup":false}
    })).await?;
    ensure!(
        conflict["isError"] == true && conflict["resultType"] == "complete",
        "{conflict}"
    );
    ensure!(!dir.join(".git/MERGE_HEAD").try_exists()?);
    ensure!(
        std::fs::read_to_string(std::path::Path::new(cwd).join("tracked"))? == "builder edit\n"
    );
    let history = client
        .call("get_work_item", json!({"work_item_id":item}))
        .await?;
    let attempt = &history["merges"][0];
    ensure!(attempt["status"] == "failed");
    let task_error = with_tasks(client, "tasks/get", json!({"taskId":attempt["task_id"]})).await?;
    ensure!(
        task_error["status"] == "completed" && task_error["result"] == conflict,
        "{task_error}"
    );
    std::fs::write(dir.join("tracked"), "initial\n")?;
    super::creation::git(&dir, &["commit", "-qam", "resolve conflicting edit"]).await?;

    let handle = with_tasks(client, "tools/call", json!({
        "name":"merge_worktree",
        "arguments":{"agent_id":agent,"work_item_id":item,"strategy":"merge_no_ff","cleanup":true}
    })).await?;
    ensure!(
        handle["resultType"] == "task" && handle["taskId"].is_string(),
        "{handle}"
    );
    let task = json!({"taskId":handle["taskId"]});
    with_tasks(client, "tasks/cancel", task.clone()).await?;
    let settled = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let current = with_tasks(client, "tasks/get", task.clone()).await?;
            if current["status"] != "working" {
                return anyhow::Ok(current);
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await??;
    ensure!(
        settled["status"] == "completed" && settled["result"]["isError"] != true,
        "{settled}"
    );
    let git: Value = serde_json::from_str(
        settled["result"]["content"][0]["text"]
            .as_str()
            .context("missing merge result")?,
    )?;
    ensure!(
        git["cleaned_up"] == true && std::fs::read_to_string(dir.join("feature"))? == "verified"
    );
    let ack = with_tasks(
        client,
        "tasks/update",
        json!({"taskId":handle["taskId"],"inputResponses":{}}),
    )
    .await?;
    ensure!(ack["resultType"] == "complete");
    Ok(settled)
}

async fn rejects_mismatched_event_headers(f: &Fixture) -> Result<()> {
    use http_body_util::{BodyExt, Full};
    let daemon = super::probe_existing_daemon(&f.state())
        .await
        .context("missing test daemon")?;
    for header in [None, Some("another.event")] {
        let socket = tokio::net::TcpStream::connect(daemon.bind).await?;
        let (mut client, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket)).await?;
        tokio::spawn(connection);
        let mut req = http::Request::post("/mcp/coordinator")
            .header("Host", daemon.bind.to_string())
            .header(
                "Authorization",
                format!("Bearer {}", daemon.coordinator_token.expose_secret()),
            )
            .header("Accept", "application/json, text/event-stream")
            .header("Content-Type", "application/json")
            .header("Mcp-Protocol-Version", "2026-07-28")
            .header("Mcp-Method", "events/poll");
        if let Some(name) = header {
            req = req.header("Mcp-Name", name);
        }
        let body = json!({"jsonrpc":"2.0","id":9,"method":"events/poll","params":{"name":"acpee.activity",
            "_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}});
        let response = client
            .send_request(req.body(Full::new(bytes::Bytes::from(body.to_string())))?)
            .await?;
        ensure!(
            response.status() == http::StatusCode::BAD_REQUEST,
            "{}",
            response.status()
        );
        let reply: Value =
            serde_json::from_slice(&response.into_body().collect().await?.to_bytes())?;
        ensure!(
            reply["id"] == 9 && reply["error"]["code"] == -32020,
            "{reply}"
        );
    }
    Ok(())
}

pub(super) async fn exercise() -> Result<()> {
    let f = Fixture::new()?;
    let mut daemon = f.daemon().await?;
    rejects_mismatched_event_headers(&f).await?;
    let mut client = f.coordinator()?;
    let discover = client.request("server/discover", json!({})).await?;
    ensure!(
        discover["capabilities"]["extensions"]["io.modelcontextprotocol/events"].is_object(),
        "{discover}"
    );
    let types = client.request("events/list", json!({})).await?;
    ensure!(types["events"][0]["delivery"] == json!(["poll"]));
    let before = poll(&mut client, &Value::Null, 10).await?;
    ensure!(before["events"] == json!([]));
    let first = cli(&f, &["create", "Implement"]).await?;
    let id = first["work_item_id"]
        .as_str()
        .context("missing work item id")?;
    let blocked = client
        .call(
            "create_work_item",
            json!({"title":"Release","depends_on":[id]}),
        )
        .await?;
    let dependent = &blocked["work_item_id"];
    ensure!(blocked["unmet_dependencies"] == json!([id]));
    let cycle=client.request("tools/call",json!({"name":"update_work_item","arguments":{"work_item_id":id,"title":"bad","depends_on":[dependent]}})).await?;
    ensure!(
        cycle["isError"] == true
            && cycle["content"][0]["text"]
                .as_str()
                .is_some_and(|s| s.contains("acyclic"))
    );
    let blocked_close=client.request("tools/call",json!({"name":"update_work_item","arguments":{"work_item_id":dependent,"state":"done"}})).await?;
    ensure!(blocked_close["isError"] == true);
    let ready = cli(&f, &["list", "--ready-only"]).await?;
    ensure!(ready["items"] == json!([first]), "{ready}");
    let page = poll(&mut client, &before["cursor"], 1).await?;
    ensure!(
        page["hasMore"] == true
            && page["truncated"] == false
            && page["events"][0]["data"]["work_item_id"] == id,
        "{page}"
    );
    ensure!(poll(&mut client, &before["cursor"], 1).await? == page);
    let old_seq = super::creation::status(&f).await?["seq"].clone();
    client.child.kill().await?;
    daemon.kill().await?;
    let mut restarted = f.daemon().await?;
    let mut reconnected = f.coordinator()?;
    let lost = reconnected
        .call(
            "await_events",
            json!({"compact":true,"since_seq":old_seq,"timeout_secs":3}),
        )
        .await?;
    ensure!(lost["resync_required"] == true && lost["timed_out"] == false);
    let replay = poll(&mut reconnected, &page["cursor"], 10).await?;
    ensure!(
        replay["events"]
            .as_array()
            .is_some_and(|events| events.len() == 1)
            && replay["events"][0]["data"]["work_item_id"] == *dependent,
        "{replay}"
    );
    ensure!(cli(&f, &["get", id]).await?["title"] == "Implement");
    cli(
        &f,
        &["update", id, "--state", "done", "--resolution", "Verified"],
    )
    .await?;
    let ready = reconnected
        .call("list_work_items", json!({"ready_only":true}))
        .await?;
    ensure!(
        ready["items"][0]["work_item_id"] == *dependent
            && ready["items"][0]["unmet_dependencies"] == json!([])
    );
    let updated = poll(&mut reconnected, &replay["cursor"], 1).await?;
    ensure!(updated["events"][0]["data"]["kind"] == "work_item.updated");
    let settled = merge_task(&f, &mut reconnected, dependent).await?;
    reconnected.child.kill().await?;
    restarted.kill().await?;
    let mut restarted = f.daemon().await?;
    let mut reconnected = f.coordinator()?;
    ensure!(
        with_tasks(
            &mut reconnected,
            "tasks/get",
            json!({"taskId":settled["taskId"]})
        )
        .await?
            == settled
    );
    let other = Fixture::new()?;
    let mut separate = other.daemon().await?;
    ensure!(cli(&other, &["list"]).await?["items"] == json!([]));
    separate.kill().await?;
    reconnected.child.kill().await?;
    restarted.kill().await?;
    Ok(())
}
