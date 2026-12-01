use super::creation::{git, init_repo, path_str, status};
use super::{BINARY, Fixture, McpClient};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use tokio::process::Command;

pub(super) fn agent(name: &str, repo: &Path) -> Value {
    json!({"name":name,"profile":"grok","role":"builder","repo_root":repo})
}

pub(super) async fn teardown(f: &Fixture, dry: bool, code: i32) -> Result<Value> {
    let mut cmd = Command::new(BINARY);
    cmd.env("ACPEE_TRASH_DIR", f.root.path().join("trash"))
        .arg("--state-dir")
        .arg(f.state())
        .arg("teardown");
    if dry {
        cmd.arg("--dry-run");
    }
    let out = cmd.output().await?;
    ensure!(
        out.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout)?;
    ensure!(
        out.status.code() == Some(code),
        "expected exit {code}: {report}"
    );
    Ok(report)
}

pub(super) fn row<'a>(report: &'a Value, name: &str) -> Result<&'a Value> {
    report["agents"]
        .as_array()
        .context("missing agents")?
        .iter()
        .find(|r| r["name"] == name)
        .with_context(|| format!("agent {name}: {report}"))
}

pub(super) fn cwd(row: &Value) -> Result<PathBuf> {
    Ok(row["cwd"].as_str().context("missing cwd")?.into())
}

pub(super) async fn spawn(client: &mut McpClient, requests: Vec<Value>) -> Result<Vec<Value>> {
    let response = client
        .call("spawn_agents", json!({"agents":requests}))
        .await?;
    let entries = response
        .as_array()
        .with_context(|| format!("bad batch: {response}"))?;
    ensure!(
        entries.iter().all(|e| e["agent_id"].is_string()),
        "{response}"
    );
    Ok(entries.to_vec())
}

pub(super) async fn live() -> Result<()> {
    let f = Fixture::new()?;
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    let mut daemon = f.daemon().await?;
    let mut coordinator = f.coordinator()?;
    let mut shared = agent("shared", &repo);
    shared["workspace_mode"] = json!("shared");
    let mut clone = agent("clone", &repo);
    clone["workspace_mode"] = json!("temp_clone");
    let workers = spawn(
        &mut coordinator,
        vec![
            agent("clean", &repo),
            agent("dirty", &repo),
            agent("committed", &repo),
            shared,
            clone,
        ],
    )
    .await?;
    let dirty = cwd(&workers[1])?;
    fs::write(dirty.join("tracked"), "changed")?;
    fs::write(dirty.join("new"), "new")?;
    fs::write(dirty.join("ignored.tmp"), "ignored")?;
    fs::write(repo.join(".git/info/exclude"), "*.tmp\n")?;
    let committed = cwd(&workers[2])?;
    git(&committed, &["commit", "--allow-empty", "-qm", "keep"]).await?;
    let orphan = "agt_00000000000000000000000000000031";
    let orphan_path = f.state().join("worktrees").join(orphan);
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            &format!("acpee/{orphan}"),
            path_str(&orphan_path)?,
        ],
    )
    .await?;
    coordinator
        .call(
            "dispatch_prompts",
            json!({"items":[{"agent_id":workers[0]["agent_id"],"prompt":"cancel"}]}),
        )
        .await?;
    let unrelated = f.root.path().join("unrelated");
    git(
        &repo,
        &["worktree", "add", "--detach", path_str(&unrelated)?],
    )
    .await?;
    fs::remove_dir_all(&unrelated)?;
    let before = git(&repo, &["worktree", "list", "--porcelain"]).await?;
    let preview = teardown(&f, true, 0).await?;
    ensure!(
        preview["totals"] == json!({"agents":5,"with_uncommitted":1,"with_unmerged":1}),
        "{preview}"
    );
    ensure!(row(&preview, "dirty")?["uncommitted_files"] == 2);
    ensure!(row(&preview, "committed")?["deletes_branch"] == false);
    ensure!(
        preview["orphans"][0]["id"] == orphan && row(&preview, "shared")?["removes"] == "nothing"
    );
    ensure!(
        before == git(&repo, &["worktree", "list", "--porcelain"]).await?
            && dirty.join("new").exists()
            && daemon.try_wait()?.is_none()
    );
    let done = teardown(&f, false, 0).await?;
    ensure!(
        done["daemon_stopped"] == true
            && row(&done, "dirty")?["removed"] == true
            && !dirty.exists(),
        "{done}"
    );
    ensure!(
        row(&done, "clean")?["branch_deleted"] == true && row(&done, "clone")?["removed"] == true
    );
    ensure!(row(&done, "committed")?["branch_deleted"] == false && !committed.exists());
    ensure!(done["kept_branches"] == json!([workers[2]["worktree_branch"]]));
    ensure!(
        git(&repo, &["branch", "--list", "acpee/*"]).await?.trim()
            == workers[2]["worktree_branch"].as_str().context("branch")?
    );
    ensure!(done["orphans"][0]["branch_deleted"] == true && !orphan_path.exists());
    ensure!(
        row(&done, "shared")?["removed"] == false
            && repo.join("tracked").is_file()
            && f.state().is_dir()
    );
    ensure!(
        git(&repo, &["worktree", "list", "--porcelain"])
            .await?
            .lines()
            .any(|line| line.starts_with("worktree ") && line.ends_with("/unrelated")),
        "teardown pruned another application's stale registration"
    );
    daemon.wait().await?;
    let second = teardown(&f, false, 0).await?;
    ensure!(
        second["agents"] == json!([])
            && second["orphans"] == json!([])
            && second["daemon_stopped"] == false,
        "{second}"
    );
    Ok(())
}

pub(super) async fn offline() -> Result<()> {
    let f = Fixture::new()?;
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    ensure!(teardown(&f, true, 0).await?["agents"] == json!([]) && !f.state().exists());
    let mut daemon = f.daemon().await?;
    let mut coordinator = f.coordinator()?;
    let workers = spawn(
        &mut coordinator,
        vec![
            agent("wrong branch", &repo),
            agent("missing directory", &repo),
        ],
    )
    .await?;
    let switched = cwd(&workers[0])?;
    git(&switched, &["switch", "-c", "user-changes"]).await?;
    coordinator
        .call(
            "steer_or_cancel",
            json!({"op":"kill_agent","agent_id":workers[1]["agent_id"]}),
        )
        .await?;
    fs::remove_dir_all(cwd(&workers[1])?)?;
    daemon.kill().await?;
    coordinator.child.kill().await?;
    let baseline = state_files(&f)?;
    let preview = teardown(&f, true, 1).await?;
    ensure!(row(&preview, "wrong branch")?["error"].is_string());
    ensure!(
        baseline == state_files(&f)?,
        "offline preview changed SQLite or discovery files"
    );
    let done = teardown(&f, false, 1).await?;
    ensure!(
        done["daemon_stopped"] == false
            && switched.exists()
            && row(&done, "wrong branch")?["error"].is_string(),
        "{done}"
    );
    ensure!(row(&done, "missing directory")?["branch_deleted"] == true);
    git(
        &switched,
        &[
            "switch",
            workers[0]["worktree_branch"].as_str().context("branch")?,
        ],
    )
    .await?;
    let retry = teardown(&f, false, 0).await?;
    ensure!(retry["totals"]["agents"] == 1 && !switched.exists());
    Ok(())
}

fn state_files(f: &Fixture) -> Result<std::collections::BTreeMap<PathBuf, Vec<u8>>> {
    fs::read_dir(f.state())?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_file())
        .map(|p| Ok((p.clone(), fs::read(p)?)))
        .collect()
}

pub(super) async fn adopted() -> Result<()> {
    let f = Fixture::new()?;
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    let managed = f.root.path().join("prepared");
    let plain = f.root.path().join("plain");
    fs::create_dir(&plain)?;
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            "caller-branch",
            path_str(&managed)?,
        ],
    )
    .await?;
    let mut daemon = f.daemon().await?;
    let mut c = f.coordinator()?;
    let mut wt = agent("existing", &repo);
    wt["workspace_path"] = json!(managed);
    let mut dir = agent("plain", &repo);
    dir["workspace_path"] = json!(plain);
    let agents = spawn(&mut c, vec![wt.clone(), dir.clone()]).await?;
    let snapshot = status(&f).await?;
    let card = row(&snapshot, "existing")?;
    for field in [
        "id",
        "name",
        "profile_id",
        "status",
        "current_tool_title",
        "last_thought",
        "last_assistant_line",
        "pending_interrupt",
        "model",
        "effort",
    ] {
        ensure!(
            card.get(field).is_some(),
            "missing flat status field {field}: {card}"
        );
    }
    ensure!(
        card["workspace_owned"] == false
            && card["worktree_branch"] == "caller-branch"
            && card["workspace_base"].is_string()
    );
    let invalid = [
        json!(f.state()),
        json!("relative"),
        json!(repo.join("missing")),
        json!(repo.join("tracked")),
    ];
    let mut bad = vec![wt];
    for path in invalid {
        let mut r = dir.clone();
        r["workspace_path"] = path;
        bad.push(r);
    }
    let failed = c.call("spawn_agents", json!({"agents":bad})).await?;
    ensure!(
        failed[0]["error"]
            .as_str()
            .is_some_and(|s| s.contains("live builder"))
            && failed
                .as_array()
                .is_some_and(|r| r.iter().all(|e| e["error"].is_string())),
        "{failed}"
    );
    spawn(&mut c,vec![json!({"name":"reviewer","profile":"grok","role":"reviewer","worktree_of":agents[0]["agent_id"]})]).await?;
    let preview = teardown(&f, true, 0).await?;
    ensure!(
        row(&preview, "plain")?["uncommitted_files"].is_null()
            && row(&preview, "plain")?["unmerged_commits"].is_null()
    );
    let rejected=c.request("tools/call",json!({"name":"merge_worktree","arguments":{"agent_id":agents[1]["agent_id"],"strategy":"merge_no_ff","cleanup":true}})).await;
    ensure!(rejected.is_err() || rejected.is_ok_and(|r| r["isError"] == true));
    fs::write(managed.join("feature"), "feature")?;
    let merged = c
        .call(
            "merge_worktree",
            json!({"agent_id":agents[0]["agent_id"],"strategy":"merge_no_ff","cleanup":true}),
        )
        .await?;
    ensure!(
        merged["cleaned_up"] == false
            && merged["removes"] == "nothing"
            && managed.join("feature").exists()
            && repo.join("feature").exists(),
        "{merged}"
    );
    let done = teardown(&f, false, 0).await?;
    let owned = row(&done, "existing")?;
    ensure!(
        owned["removes"] == "nothing"
            && owned["removed"] == false
            && owned["unmerged_commits"] == 0,
        "{done}"
    );
    ensure!(plain.is_dir() && managed.join("feature").exists());
    daemon.wait().await?;
    Ok(())
}
