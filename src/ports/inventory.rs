use super::error::AppError;
use crate::domain::agent::WorkspaceMode;
use async_trait::async_trait;
use std::collections::BTreeSet;
use std::path::PathBuf;
#[derive(Clone)]
pub(crate) struct WorkspaceTarget {
    pub id: String,
    pub name: Option<String>,
    pub mode: WorkspaceMode,
    pub owned: bool,
    pub base: Option<String>,
    pub cwd: PathBuf,
    pub repo: PathBuf,
    pub branch: Option<String>,
}

#[derive(Default)]
pub(crate) struct Removal {
    pub removed: bool,
    pub branch_deleted: bool,
    pub backup_ref: Option<String>,
}

#[derive(Default)]
pub(crate) struct WorkspaceInspection {
    pub dirty: Option<usize>,
    pub commits: Option<u64>,
    pub exists: bool,
    pub registered: bool,
    pub tip: Option<String>,
    pub(crate) branch_elsewhere: bool,
    pub(crate) unfinished: bool,
    pub(crate) locked: bool,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BranchCleanup {
    IfClean,
    Discard,
}

impl WorkspaceInspection {
    pub fn deletes_branch(&self) -> bool {
        self.commits == Some(0) && self.tip.is_some() && !self.branch_elsewhere
    }
}

#[async_trait]
pub(crate) trait WorkspaceInventory: Send + Sync {
    fn orphan_ids(
        &self,
        recorded: &BTreeSet<String>,
    ) -> Result<BTreeSet<(String, String)>, AppError>;
    async fn orphan_target(
        &self,
        id: &str,
        folder: &str,
        known_repos: &BTreeSet<PathBuf>,
    ) -> Result<WorkspaceTarget, AppError>;
    async fn inspect_target(
        &self,
        target: &WorkspaceTarget,
    ) -> Result<WorkspaceInspection, AppError>;
    fn trash_pending(&self, sweep: bool) -> bool;
    async fn backup(
        &self,
        target: &WorkspaceTarget,
        view: &WorkspaceInspection,
    ) -> Result<Option<String>, AppError>;
    async fn remove_target(
        &self,
        target: &WorkspaceTarget,
        view: &WorkspaceInspection,
        policy: BranchCleanup,
        result: &mut Removal,
    ) -> Result<(), AppError>;
}
