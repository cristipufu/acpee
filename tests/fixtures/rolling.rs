use super::{
    Fixture, McpClient,
    creation::{init_repo, status},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

async fn next(c: &mut McpClient, seq: &Value) -> Result<Value> {
    c.call("await_events",json!({"group_id":"pool","since_seq":seq,"wake_on":"interrupt_or_any_done","timeout_secs":3})).await
}

pub(super) async fn exercise() -> Result<()> {
    let f = Fixture::new()?;
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    let mut daemon = f.daemon().await?;
    let mut c = f.coordinator()?;
    let agents=c.call("spawn_agents",json!({"agents":vec![json!({"name":"slot","role":"builder","profile":"grok","repo_root":repo,"group_id":"pool"});3]})).await?;
    let start = status(&f).await?["seq"].clone();
    let items=agents.as_array().context("agents")?.iter().enumerate().map(|(i,a)|json!({"agent_id":a["agent_id"],"prompt":if i==0 {"pool progress"}else{"hold slot"}})).collect::<Vec<_>>();
    let dispatch = c.call("dispatch_prompts", json!({"items":items})).await?;
    let completed = next(&mut c, &start).await?;
    let tasks = completed["tasks"].as_array().context("tasks")?;
    ensure!(
        completed["timed_out"] == false
            && tasks.iter().filter(|t| t["status"] == "working").count() == 2,
        "{completed}"
    );
    let full = tasks
        .iter()
        .find(|t| t["status"] == "completed")
        .context("tool activity woke rolling pool before any task settled")?;
    ensure!(full["outcome"]["assistant_text"] == "finished turn 1");
    let compact = c
        .call(
            "await_events",
            json!({"group_id":"pool","since_seq":dispatch[0]["wait_seq"],
        "compact":true,"wake_on":"interrupt_or_any_done","timeout_secs":3}),
        )
        .await?;
    ensure!(
        compact["timed_out"] == false
            && compact["tasks"]
                .as_array()
                .context("compact tasks")?
                .iter()
                .any(|t| t["id"] == full["id"]
                    && t["summary"] == "finished turn 1"
                    && t.get("outcome").is_none()),
        "{compact}"
    );
    c.call(
        "steer_or_cancel",
        json!({"agent_id":agents[1]["agent_id"],"op":"cancel_turn"}),
    )
    .await?;
    let second = next(&mut c, &completed["seq"]).await?;
    let delta = c
        .call(
            "await_events",
            json!({"group_id":"pool","since_seq":compact["seq"],
        "compact":true,"wake_on":"interrupt_or_any_done","timeout_secs":3}),
        )
        .await?;
    let fresh = delta["tasks"].as_array().context("compact delta")?;
    ensure!(
        fresh.len() == 2
            && fresh.iter().any(|t| t["status"] == "cancelled")
            && fresh.iter().all(|t| t["id"] != full["id"]),
        "{delta}"
    );
    let rows = second["tasks"].as_array().context("tasks")?;
    let old = rows
        .iter()
        .find(|t| t["id"] == full["id"])
        .context("older task")?;
    ensure!(
        old == &json!({"id":full["id"],"agent_id":full["agent_id"],"status":"completed","outcome_chars":serde_json::to_string(&full["outcome"])?.chars().count()}),
        "{old}"
    );
    ensure!(
        rows.iter()
            .any(|t| t["status"] == "cancelled" && t.get("outcome").is_some())
    );
    let inspection = c
        .call(
            "inspect_agent",
            json!({"agent_id":full["agent_id"],"task_id":full["id"],"include_files":false}),
        )
        .await?;
    ensure!(inspection["tasks"][0]["outcome"] == full["outcome"]);
    c.call(
        "steer_or_cancel",
        json!({"agent_id":agents[2]["agent_id"],"op":"kill_agent"}),
    )
    .await?;
    let death = next(&mut c, &second["seq"]).await?;
    ensure!(death["timed_out"] == false);
    daemon.kill().await?;
    Ok(())
}
