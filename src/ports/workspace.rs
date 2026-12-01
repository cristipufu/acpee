use crate::domain::agent::WorkspaceMode;
use crate::domain::ids::AgentId;
use crate::ports::error::AppError;
use async_trait::async_trait;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct ProvisionedWorkspace {
    pub agent_name: Option<String>,
    pub mode: WorkspaceMode,
    pub owned: bool,
    pub base: Option<String>,
    pub repo_root: PathBuf,
    pub cwd: PathBuf,
    pub worktree_branch: Option<String>,
}

#[derive(Debug, Clone)]
pub enum SeedReport {
    Copied {
        files: u64,
        bytes: u64,
        reflinked: u64,
        millis: u64,
    },
    Skipped {
        skipped: String,
    },
    Error {
        error: String,
    },
}
impl SeedReport {
    pub fn skipped(reason: &str) -> Self {
        Self::Skipped {
            skipped: reason.into(),
        }
    }
}
/// Strategy used by `merge_worktree` to integrate or discard a `git_worktree` builder's changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeStrategy {
    /// Auto-snapshots any uncommitted worktree edits onto `acpee/<agent_id>` and merges into `repo_root`'s current branch with `git merge --no-ff`. Aborts cleanly and preserves the worktree if conflicts occur.
    MergeNoFf,
    /// Auto-snapshots uncommitted worktree edits and cherry-picks the commit onto `repo_root`'s current branch. Aborts cleanly on conflict.
    CherryPick,
    /// Skips integration. With cleanup, saves dirty files to a backup ref and removes the owned workspace and temporary branch.
    Discard,
}

#[derive(Debug, Clone)]
pub struct WorkspaceMergeOutcome {
    pub strategy: MergeStrategy,
    pub committed_worktree_changes: bool,
    pub summary: String,
    pub cleaned_up: bool,
    pub removes: &'static str,
}

#[async_trait]
pub trait WorkspaceManager: Send + Sync {
    async fn seed(
        &self,
        workspace: &ProvisionedWorkspace,
        patterns: Option<&[String]>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> SeedReport;
    fn existing_directory(&self, path: &Path) -> Result<PathBuf, AppError>;
    async fn adopt(&self, repo: &Path, path: &Path) -> Result<ProvisionedWorkspace, AppError>;
    fn planned_cwd(&self, repo: &Path, id: &AgentId, mode: WorkspaceMode) -> PathBuf;

    async fn provision_cancellable(
        &self,
        repo: &Path,
        id: &AgentId,
        mode: WorkspaceMode,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<ProvisionedWorkspace, AppError> {
        let _ = cancel;
        self.provision(repo, id, mode).await
    }

    async fn provision(
        &self,
        repo_root: &Path,
        agent_id: &AgentId,
        mode: WorkspaceMode,
    ) -> Result<ProvisionedWorkspace, AppError>;

    /// Returns no listing after the workspace has been cleaned up.
    async fn changed_files(&self, workspace_cwd: &Path) -> Result<Option<Vec<String>>, AppError>;

    async fn merge_or_discard(
        &self,
        workspace: &ProvisionedWorkspace,
        strategy: MergeStrategy,
        cleanup: bool,
    ) -> Result<WorkspaceMergeOutcome, AppError>;

    async fn preserve_before_stop(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError>;

    async fn rollback(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError> {
        self.cleanup(workspace).await
    }

    async fn cleanup(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError>;
}
