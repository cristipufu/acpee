use super::{BINARY, Fixture};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

pub(super) async fn git(repo: &Path, args: &[&str]) -> Result<String> {
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new("git")
            .current_dir(repo)
            .args(args)
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    ensure!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8(out.stdout)?)
}

pub(super) async fn init_repo(repo: &Path) -> Result<()> {
    fs::create_dir(repo)?;
    git(repo, &["init", "-b", "main"]).await?;
    git(repo, &["config", "user.email", "acpee-test@localhost"]).await?;
    git(repo, &["config", "user.name", "acpee test"]).await?;
    fs::write(repo.join("tracked"), "initial\n")?;
    git(repo, &["add", "."]).await?;
    git(repo, &["commit", "-qm", "initial"]).await?;
    Ok(())
}

pub(super) async fn status(f: &Fixture) -> Result<Value> {
    let output = Command::new(BINARY)
        .arg("--state-dir")
        .arg(f.state())
        .arg("status")
        .output()
        .await?;
    ensure!(output.status.success());
    Ok(serde_json::from_slice(&output.stdout)?)
}

pub(super) fn path_str(path: &Path) -> Result<&str> {
    path.to_str().context("test path needs UTF-8")
}

fn quote(path: &Path) -> Result<String> {
    Ok(format!(
        "'{}'",
        path_str(path)?.replace('\\', "/").replace('\'', "'\"'\"'")
    ))
}

pub(super) fn filter_helper(phase: &str, root: &Path) -> Result<()> {
    let locks = root.join("locks");
    let file = fs::File::create(locks.join(format!("{phase}-{}", std::process::id())))?;
    file.lock()?;
    if phase == "child" {
        std::thread::sleep(Duration::from_secs(90));
        return Ok(());
    }
    if root.join("fail").exists() {
        anyhow::bail!("injected checkout failure");
    }
    let mut child = std::process::Command::new(std::env::current_exe()?)
        .args(["--acpee-test-filter", "child"])
        .arg(root)
        .stdin(Stdio::null())
        .spawn()?;
    child.wait()?;
    Ok(())
}

async fn wait_for(mut condition: impl FnMut() -> bool) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(25), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .context("timed out waiting for fixture state")
}

async fn assert_clean(f: &Fixture, repo: &Path) -> Result<()> {
    let worktrees = f.state().join("worktrees");
    wait_for(|| fs::read_dir(&worktrees).is_ok_and(|mut d| d.next().is_none())).await?;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if status(f).await?["agents"] == json!([])
                && git(repo, &["branch", "--list", "acpee/*"])
                    .await?
                    .trim()
                    .is_empty()
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    ensure!(
        git(repo, &["worktree", "list", "--porcelain"])
            .await?
            .lines()
            .filter(|l| l.starts_with("worktree "))
            .count()
            == 1
    );
    for marker in fs::read_dir(f.root.path().join("locks"))? {
        fs::File::open(marker?.path())?
            .try_lock()
            .context("git child survived rollback")?;
    }
    Ok(())
}

pub(super) async fn exercise() -> Result<()> {
    let f = Fixture::new()?;
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    fs::create_dir(f.root.path().join("locks"))?;
    fs::write(repo.join(".gitattributes"), "tracked filter=acpeetest\n")?;
    git(&repo, &["add", "."]).await?;
    git(&repo, &["commit", "-qm", "filter fixture"]).await?;
    let filter = format!(
        "{} --acpee-test-filter parent {}",
        quote(&std::env::current_exe()?)?,
        quote(f.root.path())?
    );
    git(&repo, &["config", "filter.acpeetest.smudge", &filter]).await?;
    git(&repo, &["config", "filter.acpeetest.required", "true"]).await?;
    git(&repo, &["config", "filter.acpeetest.clean", "cat"]).await?;
    let mut daemon = f.daemon_with_timeout(6).await?;
    let mut client = f.coordinator()?;
    let agent = json!({"name":"under load","profile":"grok","role":"builder","repo_root":repo});
    fs::write(f.root.path().join("fail"), "")?;
    let failed = client
        .call("spawn_agents", json!({"agents":[agent]}))
        .await?;
    ensure!(
        failed[0]["error"]
            .as_str()
            .is_some_and(|s| s.contains("worktree add")),
        "{failed}"
    );
    assert_clean(&f, &repo).await?;
    fs::remove_file(f.root.path().join("fail"))?;
    let failed = client
        .call("spawn_agents", json!({"agents":[agent]}))
        .await?;
    ensure!(
        failed[0]["error"]
            .as_str()
            .is_some_and(|s| s.contains("slow git limit (6 s)")),
        "{failed}"
    );
    assert_clean(&f, &repo).await?;
    daemon.kill().await?;
    client.child.kill().await?;
    let mut daemon = f.daemon_with_timeout(90).await?;
    let locks = f.root.path().join("locks");
    for e in fs::read_dir(&locks)? {
        fs::remove_file(e?.path())?;
    }
    let mut shim = Command::new(BINARY)
        .arg("--state-dir")
        .arg(f.state())
        .arg("stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let call = json!({"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"spawn_agents","arguments":{"agents":vec![agent;5]},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}});
    shim.stdin
        .as_mut()
        .context("stdio")?
        .write_all(format!("{call}\n").as_bytes())
        .await?;
    wait_for(|| fs::read_dir(&locks).is_ok_and(|d| d.count() >= 6)).await?;
    let started = std::time::Instant::now();
    let snapshot = status(&f).await?;
    let elapsed = started.elapsed();
    ensure!(
        elapsed < Duration::from_millis(200),
        "CLI status during blocked git checkout took {elapsed:?}"
    );
    eprintln!("CLI status with five spawning builders and three blocked checkouts: {elapsed:?}");
    let agents = snapshot["agents"].as_array().context("agents")?;
    ensure!(
        agents.len() == 5 && agents.iter().all(|a| a["status"] == "spawning"),
        "{snapshot}"
    );
    ensure!(fs::read_dir(f.state().join("worktrees"))?.count() == 3);
    shim.kill().await?;
    assert_clean(&f, &repo).await?;
    daemon.kill().await?;
    git(&repo, &["config", "--unset", "filter.acpeetest.required"]).await?;
    git(&repo, &["config", "--unset", "filter.acpeetest.smudge"]).await?;
    let initial = "agt_00000000000000000000000000000001";
    let kept = "agt_00000000000000000000000000000002";
    for id in [initial, kept] {
        let path = f.state().join("worktrees").join(id);
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-b",
                &format!("acpee/{id}"),
                path_str(&path)?,
            ],
        )
        .await?;
        if id == initial {
            git(
                &repo,
                &[
                    "worktree",
                    "lock",
                    "--reason",
                    "initializing",
                    path_str(&path)?,
                ],
            )
            .await?;
        }
    }
    let mut daemon = f.daemon().await?;
    let orphans = status(&f).await?["orphans"].clone();
    ensure!(
        orphans
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0].as_str().is_some_and(|s| s.ends_with(kept))),
        "{orphans}"
    );
    ensure!(!f.state().join("worktrees").join(initial).exists());
    ensure!(
        git(&repo, &["branch", "--list", &format!("acpee/{initial}")])
            .await?
            .trim()
            .is_empty()
    );
    daemon.kill().await?;
    Ok(())
}
