use super::Fixture;
use super::creation::{git, init_repo, path_str};
use super::teardown::{agent, cwd, row, spawn, teardown};
use anyhow::{Context, Result, ensure};
use serde_json::json;
use std::{
    fs,
    path::Path,
    time::{Duration, SystemTime},
};

pub(super) async fn backups() -> Result<()> {
    let f = Fixture::new()?;
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    fs::write(repo.join("obsolete"), "old\n")?;
    fs::write(repo.join(".gitignore"), "target/\n")?;
    git(&repo, &["add", "."]).await?;
    git(&repo, &["commit", "-qm", "fixture"]).await?;
    let mut daemon = f.daemon().await?;
    let mut c = f.coordinator()?;
    let mut clone = agent("clone", &repo);
    clone["workspace_mode"] = json!("temp_clone");
    let workers = spawn(
        &mut c,
        vec![
            agent("dirty", &repo),
            agent("fail", &repo),
            clone,
            agent("discard", &repo),
            agent("clean", &repo),
        ],
    )
    .await?;
    for worker in &workers[..4] {
        let path = cwd(worker)?;
        fs::write(path.join("tracked"), "changed\n")?;
        fs::remove_file(path.join("obsolete"))?;
        fs::write(path.join("new"), "new\n")?;
        fs::create_dir(path.join("target"))?;
        fs::write(path.join("target").join("ignored"), "cache")?;
    }
    let backup = |i: usize| -> Result<String> {
        Ok(format!(
            "refs/acpee-backup/{}",
            workers[i]["agent_id"].as_str().context("id")?
        ))
    };
    let failed = cwd(&workers[1])?;
    git(&failed, &["add", "tracked"]).await?;
    let index = git(
        &failed,
        &["rev-parse", "--path-format=absolute", "--git-path", "index"],
    )
    .await?;
    let index_before = fs::read(index.trim())?;
    git(
        &repo,
        &["update-ref", &format!("{}/block", backup(1)?), "HEAD"],
    )
    .await?;
    git(&repo, &["config", "commit.gpgSign", "true"]).await?;
    let pre = teardown(&f, true, 0).await?;
    ensure!(
        row(&pre, "dirty")?["would_back_up"] == true
            && row(&pre, "dirty")?["backup_ref"].is_null()
            && row(&pre, "clean")?["would_back_up"] == false
    );
    ensure!(
        git(
            &repo,
            &["for-each-ref", "--format=%(refname)", "refs/acpee-backup"]
        )
        .await?
        .lines()
        .count()
            == 1
    );
    c.call(
        "merge_worktree",
        json!({"agent_id":workers[3]["agent_id"],"strategy":"discard","cleanup":true}),
    )
    .await?;
    ensure!(!cwd(&workers[3])?.exists());
    let done = teardown(&f, false, 1).await?;
    ensure!(
        row(&done, "fail")?["error"]
            .as_str()
            .is_some_and(|s| s.contains("backup"))
            && failed.exists(),
        "{done}"
    );
    ensure!(
        fs::read(index.trim())? == index_before
            && fs::read_to_string(failed.join("tracked"))? == "changed\n"
    );
    ensure!(
        row(&done, "dirty")?["backup_ref"] == backup(0)?
            && row(&done, "clone")?["backup_ref"] == backup(2)?
    );
    ensure!(row(&done, "clean")?["backup_ref"].is_null() && !cwd(&workers[4])?.exists());
    for i in [0, 2, 3] {
        let restored = f.root.path().join(format!("restored-{i}"));
        git(
            &repo,
            &[
                "worktree",
                "add",
                "--detach",
                path_str(&restored)?,
                &backup(i)?,
            ],
        )
        .await?;
        ensure!(
            fs::read_to_string(restored.join("tracked"))? == "changed\n"
                && fs::read_to_string(restored.join("new"))? == "new\n"
                && !restored.join("obsolete").exists()
                && !restored.join("target").exists()
        );
        ensure!(
            git(&repo, &["log", "-1", "--format=%an %ae %s", &backup(i)?])
                .await?
                .contains(&format!(
                    "acpee acpee@localhost acpee backup: {} (",
                    workers[i]["name"].as_str().context("name")?
                ))
        );
    }
    daemon.wait().await?;
    git(
        &repo,
        &["update-ref", "-d", &format!("{}/block", backup(1)?)],
    )
    .await?;
    ensure!(row(&teardown(&f, false, 0).await?, "fail")?["backup_ref"] == backup(1)?);
    Ok(())
}

async fn wait_removed(path: &Path) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(30), async {
        while path.exists() {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;
    Ok(())
}

pub(super) async fn branches_and_trash() -> Result<()> {
    let f = Fixture::new()?;
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    let trash = f.root.path().join("trash");
    fs::create_dir(&trash)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&trash, fs::Permissions::from_mode(0o700))?;
    }
    let lease = fs::File::create(trash.join(".acpee-trash-v1"))?;
    lease.lock()?;
    let mut daemon = f.daemon().await?;
    let mut c = f.coordinator()?;
    let workers = spawn(
        &mut c,
        vec![
            agent("ff", &repo),
            agent("noff", &repo),
            agent("unique", &repo),
            agent("locked", &repo),
        ],
    )
    .await?;
    for (i, strategy) in ["--ff-only", "--no-ff"].iter().enumerate() {
        let path = cwd(&workers[i])?;
        git(&path, &["commit", "--allow-empty", "-qm", strategy]).await?;
        git(
            &repo,
            &[
                "merge",
                strategy,
                "--no-edit",
                workers[i]["worktree_branch"].as_str().context("branch")?,
            ],
        )
        .await?;
    }
    git(
        &cwd(&workers[2])?,
        &["commit", "--allow-empty", "-qm", "keep"],
    )
    .await?;
    git(&repo, &["worktree", "lock", path_str(&cwd(&workers[3])?)?]).await?;
    let path = cwd(&workers[0])?;
    fs::write(repo.join(".git/info/exclude"), "target/\n")?;
    fs::create_dir(path.join("target"))?;
    for n in 0..1024 {
        fs::write(path.join("target").join(n.to_string()), "cache")?;
    }
    let done = teardown(&f, false, 0).await?;
    ensure!(done["draining"] == true && !path.exists(), "{done}");
    ensure!(
        row(&done, "ff")?["unmerged_commits"] == 0
            && row(&done, "noff")?["branch_deleted"] == true
            && done["kept_branches"] == json!([workers[2]["worktree_branch"]])
    );
    ensure!(
        !git(&repo, &["worktree", "list", "--porcelain"])
            .await?
            .contains("agt_")
    );
    let relocated = fs::read_dir(&trash)?.collect::<std::io::Result<Vec<_>>>()?;
    ensure!(
        relocated
            .iter()
            .any(|e| e.path().join("target").join("1023").exists())
    );
    ensure!(!relocated.iter().any(|e| {
        e.file_name()
            .to_string_lossy()
            .starts_with(workers[3]["agent_id"].as_str().unwrap_or("missing"))
    }));
    drop(lease);
    for e in relocated {
        if e.path().is_dir() {
            wait_removed(&e.path()).await?;
        }
    }
    daemon.wait().await?;
    ensure!(teardown(&f, false, 0).await?["draining"] == false);
    let stale = trash.join("agt_00000000000000000000000000000000-100");
    fs::create_dir(&stale)?;
    let mut next = f.daemon().await?;
    wait_removed(&stale).await?;
    // A non-directory at the configured trash path forces synchronous removal.
    fs::remove_dir_all(&trash)?;
    fs::write(&trash, "unavailable")?;
    let mut c = f.coordinator()?;
    let remaining = spawn(&mut c, vec![agent("fallback", &repo)]).await?;
    let done = teardown(&f, false, 0).await?;
    ensure!(
        row(&done, "fallback")?["removed"] == true
            && !cwd(&remaining[0])?.exists()
            && done["draining"] == false
    );
    next.wait().await?;
    Ok(())
}

pub(super) async fn seeding() -> Result<()> {
    seed_on_volume(Fixture::new()?, false).await
}

pub(super) async fn seed_on_volume(f: Fixture, require_clone: bool) -> Result<()> {
    let repo = f.root.path().join("repo");
    init_repo(&repo).await?;
    fs::write(repo.join(".gitignore"), "target/\nother.cache\n")?;
    git(&repo, &["add", ".gitignore"]).await?;
    git(&repo, &["commit", "-qm", "ignore caches"]).await?;
    let cache = repo.join("target");
    fs::create_dir_all(cache.join("exclude"))?;
    fs::write(cache.join("exclude").join("miss"), "excluded")?;
    fs::write(repo.join("other.cache"), "other")?;
    fs::write(repo.join("tracked"), "must not replace checked-out data")?;
    let contents = "warm cache".repeat(26_215);
    fs::write(cache.join("artifact"), &contents)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(cache.join("artifact"), fs::Permissions::from_mode(0o751))?;
        std::os::unix::fs::symlink(f.root.path(), cache.join("link"))?;
    }
    fs::OpenOptions::new()
        .write(true)
        .open(cache.join("artifact"))?
        .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_600_000_000))?;
    let stamp = fs::metadata(cache.join("artifact"))?.modified()?;
    let nested = cache.join("nested");
    init_repo(&nested).await?;
    // Exercise the default on the runner's actual volume (e.g. APFS vs. NTFS).
    let probe = reflink_copy::reflink(cache.join("artifact"), f.root.path().join("probe")).is_ok();
    ensure!(
        !require_clone || probe,
        "CI fixture volume must support file cloning"
    );
    let mut first = f.daemon().await?;
    let mut client = f.coordinator()?;
    let mut req = agent("default", &repo);
    req["copy_ignored"] = json!(["target/artifact"]);
    let result = spawn(&mut client, vec![req]).await?;
    if probe {
        ensure!(result[0]["seed"]["reflinked"] == 1, "{result:?}");
    } else {
        ensure!(
            result[0]["seed"]["skipped"].is_string()
                && !cwd(&result[0])?.join("target/artifact").exists(),
            "{result:?}"
        );
    }
    teardown(&f, false, 0).await?;
    first.wait().await?;
    let mut daemon = f.daemon_with_copy_policy(300, true).await?;
    let mut c = f.coordinator()?;
    let none = spawn(&mut c, vec![agent("none", &repo)]).await?;
    ensure!(none[0]["seed"]["skipped"].is_string() && !cwd(&none[0])?.join("target").exists());
    fs::write(
        repo.join(".worktreeinclude"),
        "target/\n!target/exclude/\ntracked\n",
    )?;
    let mut override_req = agent("override", &repo);
    override_req["copy_ignored"] = json!(["other.cache"]);
    let mut empty = agent("empty", &repo);
    empty["copy_ignored"] = json!([]);
    let seeded = spawn(&mut c, vec![agent("seed", &repo), override_req, empty]).await?;
    let path = cwd(&seeded[0])?;
    let artifact = path.join("target/artifact");
    ensure!(
        seeded[0]["seed"]["files"].as_u64().unwrap_or(0) > 0,
        "{seeded:?}"
    );
    ensure!(
        fs::read_to_string(&artifact)? == contents
            && fs::metadata(&artifact)?.modified()? == stamp
            && fs::read_to_string(path.join("tracked"))? == "initial\n"
    );
    ensure!(
        !path.join("target/exclude").exists()
            && !path.join("target/nested").exists()
            && !path.join("other.cache").exists()
    );
    ensure!(
        cwd(&seeded[1])?.join("other.cache").exists()
            && !cwd(&seeded[1])?.join("target").exists()
            && seeded[2]["seed"]["skipped"].is_string()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            fs::metadata(&artifact)?.permissions().mode() & 0o777 == 0o751
                && fs::read_link(path.join("target/link"))? == f.root.path()
        );
    }
    fs::write(&artifact, "private builder change")?;
    ensure!(fs::read_to_string(cache.join("artifact"))? == contents);
    fs::remove_file(repo.join(".worktreeinclude"))?;
    fs::create_dir(repo.join(".worktreeinclude"))?;
    let bad = spawn(&mut c, vec![agent("cold", &repo)]).await?;
    ensure!(
        bad[0]["seed"]["error"].is_string()
            && bad[0]["acp_session_id"].is_string()
            && !cwd(&bad[0])?.join("target").exists()
    );
    teardown(&f, false, 0).await?;
    daemon.wait().await?;
    Ok(())
}

pub(super) async fn concurrent_coordinators() -> Result<()> {
    let a = Fixture::new()?;
    let b = Fixture::new()?;
    let repo = a.root.path().join("repo");
    init_repo(&repo).await?;
    let (mut da, mut db) = tokio::try_join!(a.daemon(), b.daemon())?;
    let (mut ca, mut cb) = (a.coordinator()?, b.coordinator()?);
    let batch = || {
        (0..3)
            .map(|id| agent(&format!("builder-{id}"), &repo))
            .collect()
    };
    let (left, right) = tokio::try_join!(spawn(&mut ca, batch()), spawn(&mut cb, batch()))?;
    for worker in left.iter().chain(&right) {
        ensure!(cwd(worker)?.join("tracked").is_file(), "{worker}");
    }
    ensure!(!repo.join(".git/acpee-worktree-registration.lock").exists());
    let (left, right) = tokio::try_join!(teardown(&a, false, 0), teardown(&b, false, 0))?;
    ensure!(left["totals"]["agents"] == 3 && right["totals"]["agents"] == 3);
    tokio::try_join!(da.wait(), db.wait())?;
    ensure!(
        git(&repo, &["branch", "--list", "acpee/*"])
            .await?
            .trim()
            .is_empty()
    );
    Ok(())
}
