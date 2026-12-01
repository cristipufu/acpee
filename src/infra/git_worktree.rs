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

pub struct GitWorkspaceManager {
    base_dir: PathBuf,
}

impl GitWorkspaceManager {
    #[must_use]
    pub fn new(base_dir: PathBuf) -> Self {
        Self { base_dir }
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
        let mut cmd = Command::new("git");
        cmd.current_dir(cwd)
            .args(args)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null())
            .env("GIT_TERMINAL_PROMPT", "0");
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.as_std_mut().creation_flags(0x0800_0000); // CREATE_NO_WINDOW
        }

        let output = tokio::time::timeout(GIT_COMMAND_TIMEOUT, cmd.output())
            .await
            .map_err(|_| {
                AppError::Workspace(format!("git command timed out: git {}", args.join(" ")))
            })?
            .map_err(|e| AppError::Workspace(format!("failed to execute git: {e}")))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(AppError::Workspace(format!(
                "`git {}` failed in `{}`: {}",
                args.join(" "),
                cwd.display(),
                stderr.trim()
            )));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

#[async_trait]
impl WorkspaceManager for GitWorkspaceManager {
    async fn provision(
        &self,
        repo_root: &Path,
        agent_id: &AgentId,
        mode: WorkspaceMode,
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
                mode,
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

                self.run_git(
                    &canonical_root,
                    &["worktree", "add", "-b", &branch, wt_str, "HEAD"],
                )
                .await?;

                let canonical_wt = tokio::fs::canonicalize(&wt_dir)
                    .await
                    .map(|p| strip_windows_verbatim_prefix(&p))
                    .unwrap_or(wt_dir);

                Ok(ProvisionedWorkspace {
                    mode,
                    repo_root: canonical_root,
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

                self.run_git(
                    &clone_parent,
                    &[
                        "clone",
                        "--no-hardlinks",
                        "--dissociate",
                        "--",
                        src_str,
                        dst_str,
                    ],
                )
                .await?;

                let canonical_clone = tokio::fs::canonicalize(&clone_dir)
                    .await
                    .map(|p| strip_windows_verbatim_prefix(&p))
                    .unwrap_or(clone_dir);

                Ok(ProvisionedWorkspace {
                    mode,
                    repo_root: canonical_root,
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
        if strategy == MergeStrategy::Discard {
            if cleanup {
                self.cleanup(workspace).await?;
            }
            return Ok(WorkspaceMergeOutcome {
                strategy,
                committed_worktree_changes: false,
                summary: "discarded worktree changes".into(),
                cleaned_up: cleanup,
            });
        }

        let Some(branch) = workspace.worktree_branch.as_deref() else {
            return Err(AppError::Workspace(
                "merge requires a `git_worktree` agent workspace".into(),
            ));
        };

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
                        branch,
                    ],
                )
                .await
            }
            MergeStrategy::CherryPick => {
                self.run_git(&workspace.repo_root, &["cherry-pick", branch])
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
        })
    }

    async fn cleanup(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError> {
        match workspace.mode {
            WorkspaceMode::Shared => Ok(()),
            WorkspaceMode::GitWorktree => {
                if workspace.cwd.exists()
                    && let Some(wt_str) = workspace.cwd.to_str()
                {
                    self.run_git(
                        &workspace.repo_root,
                        &["worktree", "remove", "--force", wt_str],
                    )
                    .await?;
                }
                if let Some(branch) = workspace.worktree_branch.as_deref() {
                    self.run_git(&workspace.repo_root, &["branch", "-D", branch])
                        .await?;
                }
                Ok(())
            }
            WorkspaceMode::TempClone => {
                if workspace.cwd.exists() {
                    tokio::fs::remove_dir_all(&workspace.cwd).await?;
                }
                Ok(())
            }
        }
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
