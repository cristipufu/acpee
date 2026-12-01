mod backup;
pub(crate) mod inventory;
mod seed;
pub(crate) mod trash;
use crate::domain::agent::WorkspaceMode;
use crate::domain::ids::AgentId;
use crate::domain::path::strip_windows_verbatim_prefix;
use crate::ports::error::AppError;
use crate::ports::workspace::{
    MergeStrategy, ProvisionedWorkspace, WorkspaceManager, WorkspaceMergeOutcome,
};
use async_trait::async_trait;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::process::Command;

const GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

const GIT_SLOW_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Default)]
struct GitOptions<'a> {
    index: Option<&'a Path>,
    alternate_objects: Option<&'a Path>,
    limit: Option<Duration>,
}
impl GitOptions<'_> {
    fn limited(duration: Duration) -> Self {
        Self {
            limit: Some(duration),
            ..Default::default()
        }
    }
}

#[derive(Clone)]
pub struct GitWorkspaceManager {
    base_dir: PathBuf,
    slow_timeout: Duration,
    trash: Option<trash::Trash>,
}

impl GitWorkspaceManager {
    #[must_use]
    pub fn new(base_dir: PathBuf) -> Self {
        Self {
            base_dir,
            slow_timeout: GIT_SLOW_TIMEOUT,
            trash: None,
        }
    }

    pub fn configured(base_dir: PathBuf) -> Result<Self, AppError> {
        let mut manager = Self::new(base_dir);
        manager.trash = trash::Trash::for_state(&manager.base_dir);
        if let Some(value) = std::env::var_os("ACPEE_GIT_SLOW_TIMEOUT_SECS") {
            let seconds = value
                .to_str()
                .and_then(|s| s.parse::<u32>().ok())
                .filter(|s| *s > 0)
                .ok_or_else(|| {
                    AppError::Workspace(
                        "ACPEE_GIT_SLOW_TIMEOUT_SECS must be a positive number of seconds".into(),
                    )
                })?;
            manager.slow_timeout = Duration::from_secs(seconds.into());
        }
        Ok(manager)
    }

    async fn creation_error(&self, id: &AgentId, error: AppError) -> AppError {
        match self.rollback_incomplete(id).await {
            Ok(()) => error,
            Err(cleanup) => AppError::Workspace(format!("{error}; rollback failed: {cleanup}")),
        }
    }

    async fn git_status_paths(&self, workspace_cwd: &Path) -> Result<Vec<String>, AppError> {
        let porcelain = self
            .run_git(workspace_cwd, &["status", "--porcelain=v1", "-uall"])
            .await?;
        let files = porcelain
            .lines()
            .filter_map(|line| line.get(3..).map(|s| s.trim().to_string()))
            .filter(|s| !s.is_empty())
            .collect();
        Ok(files)
    }

    async fn run_git(&self, cwd: &Path, args: &[&str]) -> Result<String, AppError> {
        self.git_until(cwd, args, &tokio_util::sync::CancellationToken::new())
            .await
    }

    async fn git_until(
        &self,
        cwd: &Path,
        args: &[&str],
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<String, AppError> {
        let output = self.git_output(cwd, args, cancel).await?;
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    async fn git_output(
        &self,
        cwd: &Path,
        args: &[&str],
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<std::process::Output, AppError> {
        self.git_with(cwd, args, cancel, GitOptions::default())
            .await
    }

    async fn git_with(
        &self,
        cwd: &Path,
        args: &[&str],
        cancel: &tokio_util::sync::CancellationToken,
        options: GitOptions<'_>,
    ) -> Result<std::process::Output, AppError> {
        use super::process_group::SupervisedProcess;
        use tokio::io::AsyncReadExt;
        let mut operation = args;
        while operation.starts_with(&["-c"]) && operation.len() >= 2 {
            operation = &operation[2..];
        }
        let slow = operation.starts_with(&["worktree", "add"])
            || operation.starts_with(&["worktree", "remove"])
            || matches!(
                operation.first(),
                Some(&"clone" | &"merge" | &"cherry-pick")
            );
        let timeout = if slow {
            self.slow_timeout
        } else {
            GIT_COMMAND_TIMEOUT
        };
        let timeout = options.limit.unwrap_or(timeout);
        let mut cmd = Command::new("git");
        cmd.current_dir(cwd)
            .args([
                "--no-optional-locks",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "gc.auto=0",
            ])
            .args(args)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null())
            .env("LC_ALL", "C")
            .env("GIT_TERMINAL_PROMPT", "0");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.as_std_mut().creation_flags(0x0800_0000); // CREATE_NO_WINDOW
        }

        for key in [
            "GIT_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_COMMON_DIR",
            "GIT_OBJECT_DIRECTORY",
            "GIT_ALTERNATE_OBJECT_DIRECTORIES",
            "GIT_NAMESPACE",
        ] {
            cmd.env_remove(key);
        }
        if let Some(objects) = options.alternate_objects {
            cmd.env(
                "GIT_ALTERNATE_OBJECT_DIRECTORIES",
                std::env::join_paths([objects])
                    .map_err(|error| AppError::Workspace(error.to_string()))?,
            );
        }
        if let Some(index) = options.index {
            cmd.env("GIT_INDEX_FILE", index);
            for role in ["AUTHOR", "COMMITTER"] {
                cmd.env(format!("GIT_{role}_NAME"), "acpee")
                    .env(format!("GIT_{role}_EMAIL"), "acpee@localhost");
            }
        }
        let mut pipes = SupervisedProcess::spawn(cmd).await?;
        drop(pipes.stdin);
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let run = async {
            let (status, _, _) = tokio::try_join!(
                pipes.process.wait(),
                async { Ok::<_, AppError>(pipes.stdout.read_to_end(&mut stdout).await?) },
                async { Ok::<_, AppError>(pipes.stderr.read_to_end(&mut stderr).await?) },
            )?;
            Ok::<_, AppError>(status)
        };
        let status = tokio::select! {
            result=run=>result,
            _=cancel.cancelled()=>Err(AppError::Workspace(format!("cancelled git {}",args.join(" ")))),
            _=tokio::time::sleep(timeout)=>Err(AppError::Workspace(format!("{} git limit ({} s) exceeded: git {}",if slow {"slow"} else {"quick"},timeout.as_secs(),args.join(" ")))),
        };
        pipes.process.terminate_and_reap(Duration::ZERO).await?;
        let output = std::process::Output {
            status: status?,
            stdout,
            stderr,
        };
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(AppError::Workspace(format!(
                "`git {}` failed in `{}`: {}",
                args.join(" "),
                cwd.display(),
                stderr.trim()
            )));
        }
        Ok(output)
    }
}

#[async_trait]
impl WorkspaceManager for GitWorkspaceManager {
    async fn seed(
        &self,
        workspace: &ProvisionedWorkspace,
        patterns: Option<&[String]>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> crate::ports::workspace::SeedReport {
        self.seed_cache(workspace, patterns, cancel).await
    }
    fn existing_directory(&self, path: &Path) -> Result<PathBuf, AppError> {
        if !path.is_absolute() || !path.is_dir() {
            return Err(AppError::Workspace(format!(
                "workspace_path must be an absolute existing directory: {}",
                path.display()
            )));
        }
        let cwd = strip_windows_verbatim_prefix(&std::fs::canonicalize(path)?);
        if cwd.starts_with(inventory::normalized(&self.base_dir)) {
            return Err(AppError::Workspace(
                "workspace_path must be outside the state directory".into(),
            ));
        }
        Ok(cwd)
    }

    async fn adopt(&self, repo: &Path, path: &Path) -> Result<ProvisionedWorkspace, AppError> {
        if !repo.is_absolute() {
            return Err(AppError::Workspace("repo_root must be absolute".into()));
        }
        let cwd = self.existing_directory(path)?;
        let repo_root = strip_windows_verbatim_prefix(&tokio::fs::canonicalize(repo).await?);
        let entries = match self.worktree_list(&repo_root).await {
            Ok(entries) => entries,
            Err(AppError::Workspace(error)) if error.contains("not a git repository") => Vec::new(),
            Err(error) => return Err(error),
        };
        let member = entries.into_iter().find(|(path, _)| path == &cwd);
        let base = if member.is_some() {
            Some(
                self.run_git(&cwd, &["rev-parse", "--verify", "HEAD^{commit}"])
                    .await?
                    .trim()
                    .to_owned(),
            )
        } else {
            None
        };
        Ok(ProvisionedWorkspace {
            agent_name: None,
            mode: if member.is_some() {
                WorkspaceMode::GitWorktree
            } else {
                WorkspaceMode::Shared
            },
            worktree_branch: member.map(|(_, b)| b).filter(|b| !b.is_empty()),
            owned: false,
            base,
            repo_root,
            cwd,
        })
    }

    fn planned_cwd(&self, repo: &Path, id: &AgentId, mode: WorkspaceMode) -> PathBuf {
        match mode {
            WorkspaceMode::Shared => inventory::normalized(repo),
            WorkspaceMode::GitWorktree => self.base_dir.join("worktrees").join(id.as_str()),
            WorkspaceMode::TempClone => self.base_dir.join("clones").join(id.as_str()),
        }
    }

    async fn provision(
        &self,
        repo_root: &Path,
        agent_id: &AgentId,
        mode: WorkspaceMode,
    ) -> Result<ProvisionedWorkspace, AppError> {
        self.provision_cancellable(
            repo_root,
            agent_id,
            mode,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
    }

    async fn provision_cancellable(
        &self,
        repo_root: &Path,
        agent_id: &AgentId,
        mode: WorkspaceMode,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<ProvisionedWorkspace, AppError> {
        if !repo_root.is_absolute() {
            return Err(AppError::Workspace("repo_root must be absolute".into()));
        }
        let raw_canonical = tokio::fs::canonicalize(repo_root).await.map_err(|e| {
            AppError::Workspace(format!(
                "invalid repository root `{}`: {e}",
                repo_root.display()
            ))
        })?;
        let canonical_root = strip_windows_verbatim_prefix(&raw_canonical);

        match mode {
            WorkspaceMode::Shared => Ok(ProvisionedWorkspace {
                agent_name: None,
                mode,
                owned: false,
                base: None,
                repo_root: canonical_root.clone(),
                cwd: canonical_root,
                worktree_branch: None,
            }),
            WorkspaceMode::GitWorktree => {
                let wt_parent = self.base_dir.join("worktrees");
                tokio::fs::create_dir_all(&wt_parent).await?;
                let wt_dir = wt_parent.join(agent_id.as_str());
                let branch = format!("acpee/{}", agent_id.as_str());

                let wt_str = wt_dir.to_str().ok_or_else(|| {
                    AppError::Workspace("non-UTF8 worktree path is unsupported".into())
                })?;

                let base = self
                    .run_git(&canonical_root, &["rev-parse", "--verify", "HEAD^{commit}"])
                    .await?;
                let base = base.trim();
                self.reserve_owner(agent_id, mode, &canonical_root, Some(base))
                    .await?;
                if let Err(error) = self
                    .git_until(
                        &canonical_root,
                        &["worktree", "add", "-b", &branch, wt_str, base],
                        cancel,
                    )
                    .await
                {
                    return Err(self.creation_error(agent_id, error).await);
                }

                let canonical_wt = tokio::fs::canonicalize(&wt_dir)
                    .await
                    .map(|p| strip_windows_verbatim_prefix(&p))
                    .unwrap_or(wt_dir);

                Ok(ProvisionedWorkspace {
                    agent_name: None,
                    mode,
                    repo_root: canonical_root,
                    owned: true,
                    base: Some(base.to_owned()),
                    cwd: canonical_wt,
                    worktree_branch: Some(branch),
                })
            }
            WorkspaceMode::TempClone => {
                let clone_parent = self.base_dir.join("clones");
                tokio::fs::create_dir_all(&clone_parent).await?;
                let clone_dir = clone_parent.join(agent_id.as_str());

                let src_str = canonical_root
                    .to_str()
                    .ok_or_else(|| AppError::Workspace("non-UTF8 repo_root".into()))?;
                let dst_str = clone_dir
                    .to_str()
                    .ok_or_else(|| AppError::Workspace("non-UTF8 clone path".into()))?;

                self.reserve_owner(agent_id, mode, &canonical_root, None)
                    .await?;
                if let Err(error) = self
                    .git_until(
                        &clone_parent,
                        &[
                            "clone",
                            "--no-hardlinks",
                            "--dissociate",
                            "--",
                            src_str,
                            dst_str,
                        ],
                        cancel,
                    )
                    .await
                {
                    return Err(self.creation_error(agent_id, error).await);
                }
                if let Ok(base) = self
                    .run_git(&clone_dir, &["rev-parse", "--verify", "HEAD"])
                    .await
                    && let Err(error) =
                        self.write_owner(agent_id, mode, &canonical_root, Some(base.trim()))
                {
                    return Err(self.creation_error(agent_id, error).await);
                }

                let canonical_clone = tokio::fs::canonicalize(&clone_dir)
                    .await
                    .map(|p| strip_windows_verbatim_prefix(&p))
                    .unwrap_or(clone_dir);

                Ok(ProvisionedWorkspace {
                    agent_name: None,
                    mode,
                    repo_root: canonical_root,
                    owned: true,
                    base: None,
                    cwd: canonical_clone,
                    worktree_branch: None,
                })
            }
        }
    }

    async fn changed_files(&self, workspace_cwd: &Path) -> Result<Option<Vec<String>>, AppError> {
        if tokio::fs::try_exists(workspace_cwd).await? {
            self.git_status_paths(workspace_cwd).await.map(Some)
        } else {
            Ok(None)
        }
    }

    async fn merge_or_discard(
        &self,
        workspace: &ProvisionedWorkspace,
        strategy: MergeStrategy,
        cleanup: bool,
    ) -> Result<WorkspaceMergeOutcome, AppError> {
        let cleanup = cleanup && workspace.owned;
        let removes = match (cleanup, workspace.mode) {
            (true, WorkspaceMode::GitWorktree) => "worktree",
            (true, WorkspaceMode::TempClone) => "clone",
            _ => "nothing",
        };
        if strategy == MergeStrategy::Discard {
            if cleanup {
                self.cleanup(workspace).await?;
            }
            return Ok(WorkspaceMergeOutcome {
                strategy,
                committed_worktree_changes: false,
                summary: if workspace.owned {
                    "discarded worktree changes"
                } else {
                    "caller-owned workspace retained"
                }
                .into(),
                cleaned_up: cleanup,
                removes,
            });
        }

        let Some(branch) = workspace.worktree_branch.as_deref() else {
            return Err(AppError::Workspace(
                "merge requires a `git_worktree` agent workspace".into(),
            ));
        };

        if workspace.cwd == workspace.repo_root
            || !self
                .worktree_list(&workspace.repo_root)
                .await?
                .iter()
                .any(|(path, selected)| path == &workspace.cwd && selected == branch)
        {
            return Err(AppError::Workspace(
                "merge needs a separate registered worktree on its original branch".into(),
            ));
        }
        // Stage & commit any uncommitted builder edits on the isolated branch first so nothing is lost.
        let dirty = !self.git_status_paths(&workspace.cwd).await?.is_empty();
        if dirty {
            self.run_git(&workspace.cwd, &["add", "-A"]).await?;
            self.run_git(
                &workspace.cwd,
                &[
                    "-c",
                    "user.name=acpee",
                    "-c",
                    "user.email=acpee@localhost",
                    "commit",
                    "-m",
                    &format!("acpee builder snapshot ({branch})"),
                ],
            )
            .await?;
        }

        let source = format!("refs/heads/{branch}");
        let merge_res = match strategy {
            MergeStrategy::MergeNoFf => {
                self.run_git(
                    &workspace.repo_root,
                    &[
                        "-c",
                        "user.name=acpee",
                        "-c",
                        "user.email=acpee@localhost",
                        "merge",
                        "--no-ff",
                        "-m",
                        &format!("Merge {branch} via acpee"),
                        &source,
                    ],
                )
                .await
            }
            MergeStrategy::CherryPick => {
                self.run_git(&workspace.repo_root, &["cherry-pick", &source])
                    .await
            }
            MergeStrategy::Discard => unreachable_discard(),
        };

        if let Err(err) = merge_res {
            // Abort half-applied merge/cherry-pick in parent repo and preserve builder worktree for recovery!
            let abort_args: &[&str] = match strategy {
                MergeStrategy::MergeNoFf => &["merge", "--abort"],
                MergeStrategy::CherryPick => &["cherry-pick", "--abort"],
                MergeStrategy::Discard => &[],
            };
            if !abort_args.is_empty() {
                let _ = self.run_git(&workspace.repo_root, abort_args).await;
            }
            return Err(AppError::Workspace(format!(
                "merge failed cleanly (parent aborted, builder worktree `{}` preserved for inspection): {err}",
                workspace.cwd.display()
            )));
        }

        if cleanup {
            self.cleanup(workspace).await?;
        }

        Ok(WorkspaceMergeOutcome {
            strategy,
            committed_worktree_changes: dirty,
            summary: format!("merged `{branch}` into `{}`", workspace.repo_root.display()),
            cleaned_up: cleanup,
            removes,
        })
    }

    async fn preserve_before_stop(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError> {
        self.preserve(workspace).await
    }

    async fn cleanup(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError> {
        self.discard(workspace).await
    }
}

const fn unreachable_discard() -> Result<String, AppError> {
    Ok(String::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn provisions_commits_merges_and_cleans_up_git_worktree() -> Result<(), AppError> {
        let tmp = tempdir()?;
        let repo = tmp.path().join("repo");
        tokio::fs::create_dir_all(&repo).await?;
        let mgr = GitWorkspaceManager::new(tmp.path().join("state"));

        mgr.run_git(&repo, &["init", "-b", "main"]).await?;
        tokio::fs::write(repo.join("README.md"), "hello\n").await?;
        mgr.run_git(&repo, &["add", "."]).await?;
        mgr.run_git(
            &repo,
            &[
                "-c",
                "user.name=test",
                "-c",
                "user.email=test@localhost",
                "commit",
                "-m",
                "init",
            ],
        )
        .await?;

        let agent_id = AgentId::generate();
        let ws = mgr
            .provision(&repo, &agent_id, WorkspaceMode::GitWorktree)
            .await?;
        assert!(ws.cwd.exists());

        tokio::fs::write(ws.cwd.join("feature.txt"), "built by worker\n").await?;
        let changed = mgr.changed_files(&ws.cwd).await?;
        assert_eq!(changed, Some(vec!["feature.txt".to_string()]));

        let outcome = mgr
            .merge_or_discard(&ws, MergeStrategy::MergeNoFf, true)
            .await?;
        assert!(outcome.committed_worktree_changes);
        assert!(outcome.cleaned_up);
        assert!(!ws.cwd.exists());
        assert!(repo.join("feature.txt").exists());
        Ok(())
    }
}
