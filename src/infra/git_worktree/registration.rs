use super::*;
use std::fs::File;
use tokio_util::sync::CancellationToken;

impl GitWorkspaceManager {
    pub(super) async fn add_worktree(
        &self,
        repo: &Path,
        cwd: &Path,
        id: &AgentId,
        branch: &str,
        base: &str,
        cancel: &CancellationToken,
    ) -> Result<(), AppError> {
        let path = cwd
            .to_str()
            .ok_or_else(|| AppError::Workspace("non-UTF8 worktree path".into()))?;
        // Git enumerates existing registrations before creating its own. A second
        // add can observe gitdir before commondir exists and abort. Only this
        // metadata step needs exclusion, including across coordinator daemons.
        let lease = self.registration_lease(repo, cancel).await?;
        self.reserve_owner(id, WorkspaceMode::GitWorktree, repo, Some(base))
            .await?;
        if let Err(error) = self
            .git_until(
                repo,
                &[
                    "worktree",
                    "add",
                    "--no-checkout",
                    "--lock",
                    "--reason",
                    "initializing",
                    "-b",
                    branch,
                    path,
                    base,
                ],
                cancel,
            )
            .await
        {
            return Err(self.creation_error(id, error).await);
        }
        drop(lease);
        // These are the checkout and post-checkout hook normally run by worktree
        // add. Keep its initializing lock until both finish, including on crash.
        let checkout = async {
            self.git_until(cwd, &["reset", "--hard", "--no-recurse-submodules"], cancel)
                .await?;
            self.git_until(
                cwd,
                &[
                    "hook",
                    "run",
                    "--ignore-missing",
                    "post-checkout",
                    "--",
                    &"0".repeat(base.len()),
                    base,
                    "1",
                ],
                cancel,
            )
            .await?;
            Ok::<_, AppError>(())
        }
        .await;
        // Unlock and failure rollback also enumerate registrations. A cancelled
        // client still owns the cleanup, so acquisition here is independent of it.
        let _lease = match self
            .registration_lease(repo, &CancellationToken::new())
            .await
        {
            Ok(lease) => lease,
            Err(error) => return Err(self.creation_error(id, error).await),
        };
        let checkout = match checkout {
            Ok(()) => self
                .git_until(repo, &["worktree", "unlock", path], cancel)
                .await
                .map(drop),
            error => error,
        };
        if let Err(error) = checkout {
            return Err(self
                .creation_error(
                    id,
                    AppError::Workspace(format!("git worktree add checkout failed: {error}")),
                )
                .await);
        }
        Ok(())
    }
    pub(super) async fn registration_lease(
        &self,
        repo: &Path,
        cancel: &CancellationToken,
    ) -> Result<File, AppError> {
        let common = self
            .git_until(
                repo,
                &["rev-parse", "--path-format=absolute", "--git-common-dir"],
                cancel,
            )
            .await?;
        acquire(Path::new(common.trim()), self.slow_timeout, cancel).await
    }
}

async fn acquire(
    common: &Path,
    timeout: Duration,
    cancel: &CancellationToken,
) -> Result<File, AppError> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if cancel.is_cancelled() {
            return Err(AppError::Workspace(
                "cancelled worktree registration".into(),
            ));
        }
        if let Some(lease) = try_acquire(common)? {
            return Ok(lease);
        }
        tokio::select! {
            _=cancel.cancelled()=>return Err(AppError::Workspace("cancelled worktree registration".into())),
            _=tokio::time::sleep_until(deadline)=>return Err(AppError::Workspace(format!("worktree registration limit ({} s) exceeded",timeout.as_secs()))),
            _=tokio::time::sleep(Duration::from_millis(20))=>{}
        }
    }
}

#[cfg(unix)]
fn try_acquire(common: &Path) -> std::io::Result<Option<File>> {
    let file = File::open(common)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

#[cfg(windows)]
fn try_acquire(common: &Path) -> std::io::Result<Option<File>> {
    use std::os::windows::fs::OpenOptionsExt;
    // Windows cannot lock a directory handle. The last close (including a
    // process crash) deletes this exclusively opened file before the next add.
    const FILE_FLAG_DELETE_ON_CLOSE: u32 = 0x0400_0000;
    match File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .share_mode(0)
        .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
        .open(common.join("acpee-worktree-registration.lock"))
    {
        Ok(file) => Ok(Some(file)),
        Err(e)
            if e.kind() == std::io::ErrorKind::AlreadyExists
                || matches!(e.raw_os_error(), Some(32 | 303)) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}
