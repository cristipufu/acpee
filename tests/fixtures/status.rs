use super::{BINARY, Fixture, probe_existing_daemon};
use anyhow::{Context, Result, ensure};
use axum::{Json, Router, routing::get};
use http_body_util::BodyExt;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::path::Path;
use tokio::process::Command;

const OLD_RESPONSE: &str = include_str!("status-v0.4.0.json");

async fn cli(state: &Path, all: bool) -> Result<Value> {
    let mut command = Command::new(BINARY);
    command.arg("--state-dir").arg(state).arg("status");
    if all {
        command.arg("--all");
    }
    let output = command.output().await?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    if !all {
        ensure!(
            output.stdout.len() < 16 * 1024,
            "status printed {} bytes",
            output.stdout.len()
        );
    }
    Ok(serde_json::from_slice(&output.stdout)?)
}

async fn legacy() -> Result<()> {
    let state = tempfile::tempdir()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let pid = std::process::id();
    std::fs::write(
        state.path().join("daemon.json"),
        serde_json::to_vec(&json!({
            "pid":pid,"bind":addr,"base_url":format!("http://{addr}"),"coordinator_token":"fixture"
        }))?,
    )?;
    let router = Router::new()
        .route(
            "/health",
            get(move || async move {
                // Older daemons under load can take longer than a second to answer.
                tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
                Json(json!({"service":"acpee","pid":pid}))
            }),
        )
        .route("/v1/status", get(|| async { OLD_RESPONSE }));
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let old: Value = serde_json::from_str(OLD_RESPONSE)?;
    let live = cli(state.path(), false).await?;
    ensure!(live["agents"] == json!([old["agents"][0]]));
    ensure!(
        live["tasks"].as_array().context("tasks")?.len() == 1
            && live["tasks"][0].get("outcome").is_none()
    );
    ensure!(
        live["totals"]
            == json!({"agents":{"live":1,"terminated":1},"tasks":{"active":1,"settled":1}})
    );
    for field in ["seq", "timed_out", "pending_interrupts", "orphans"] {
        ensure!(live[field] == old[field]);
    }
    let all = cli(state.path(), true).await?;
    ensure!(
        all["agents"] == old["agents"]
            && all["tasks"] == old["tasks"]
            && all["totals"] == live["totals"]
    );
    server.abort();
    Ok(())
}

fn populate(conn: &mut Connection) -> Result<()> {
    let old: Value = serde_json::from_str(OLD_RESPONSE)?;
    let tx = conn.transaction()?;
    for index in 0..35 {
        let mut agent = old["agents"][0].clone();
        agent["id"] = json!(format!("agt_fixture_{index}"));
        agent["status"] = json!(match index {
            0 => "running_turn",
            1 => "awaiting_interrupt",
            2 => "failed",
            3..=4 => "idle",
            _ => "terminated",
        });
        tx.execute(
            "INSERT INTO agents VALUES (?1,?2,?3,?4)",
            params![
                agent["id"].as_str(),
                agent["status"].as_str(),
                index,
                agent.to_string()
            ],
        )?;
    }
    for index in 0..102_u16 {
        let mut task = old["tasks"][0].clone();
        task["id"] = json!(format!("tsk_fixture_{index}"));
        task["updated_at_epoch_ms"] = json!(4_000_000_000_000_i64 + i64::from(index));
        task["prompt"] = task["prompt_preview"].take();
        let agent = format!("agt_fixture_{}", index % 35);
        task["agent_id"] = json!(agent);
        task["status"] = json!(match index {
            0 => "working",
            1 => "input_required",
            _ => ["completed", "failed", "cancelled"][usize::from(index % 3)],
        });
        if index < 2 {
            task["outcome"] = Value::Null;
        } else {
            task["outcome"]["assistant_text"] = json!("x".repeat(12_000));
        }
        tx.execute(
            "INSERT INTO tasks VALUES (?1,?2,?3,?4,?5)",
            params![
                task["id"].as_str(),
                agent,
                task["status"].as_str(),
                task["updated_at_epoch_ms"].as_i64(),
                task.to_string()
            ],
        )?;
    }
    tx.commit()?;
    Ok(())
}

async fn daemon_status(fixture: &Fixture) -> Result<Value> {
    let info = probe_existing_daemon(&fixture.state())
        .await
        .context("discovery")?;
    let socket = tokio::net::TcpStream::connect(info.bind).await?;
    let (mut client, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket)).await?;
    tokio::spawn(connection);
    let response = client
        .send_request(
            http::Request::get("/v1/status")
                .header("Host", info.bind.to_string())
                .header(
                    "Authorization",
                    format!("Bearer {}", info.coordinator_token.expose_secret()),
                )
                .body(http_body_util::Empty::<bytes::Bytes>::new())?,
        )
        .await?;
    ensure!(response.status().is_success());
    let body = response.into_body().collect().await?.to_bytes();
    ensure!(body.len() < 16 * 1024);
    Ok(serde_json::from_slice(&body)?)
}

pub(super) async fn exercise() -> Result<()> {
    legacy().await?;
    let fixture = Fixture::new()?;
    let mut daemon = fixture.daemon().await?;
    let mut db = Connection::open(fixture.state().join("acpee.db"))?;
    populate(&mut db)?;
    let live = cli(&fixture.state(), false).await?;
    let all = cli(&fixture.state(), true).await?;
    ensure!(
        live["totals"]
            == json!({"agents":{"live":5,"terminated":30},"tasks":{"active":2,"settled":100}})
    );
    ensure!(all["totals"] == live["totals"]);
    ensure!(live["agents"].as_array().context("agents")?.len() == 5);
    ensure!(live["tasks"].as_array().context("tasks")?.len() == 2);
    ensure!(!live.to_string().contains("\"outcome\""));
    ensure!(all["agents"].as_array().context("agents")?.len() == 35);
    ensure!(all["tasks"].as_array().context("tasks")?.len() == 102);
    ensure!(
        all["tasks"]
            .as_array()
            .context("tasks")?
            .iter()
            .filter(|t| t["outcome"]["assistant_text"]
                .as_str()
                .is_some_and(|s| s.len() == 12_000))
            .count()
            == 100
    );

    let writer = db.transaction()?;
    writer.execute("DELETE FROM tasks", [])?;
    ensure!(
        daemon_status(&fixture).await? == live,
        "status must read the last committed state"
    );
    writer.commit()?;
    ensure!(
        cli(&fixture.state(), false).await?["totals"]["tasks"] == json!({"active":0,"settled":0})
    );
    daemon.kill().await?;
    Ok(())
}
