use super::{
    error::AppError,
    workspace::{MergeStrategy, WorkspaceMergeOutcome},
};
use crate::domain::{
    agent::RolePreset,
    ids::{AgentId, TaskId, WorkItemId},
    interrupt::InterruptRecord,
    task::TaskRecord,
    work_item::{WorkItemChanges, WorkItemState, WorkItemSummary},
};
use std::path::PathBuf;

/// Cursor values are the last returned IDs, stable across daemon restarts.
pub const BOARD_PAGE_SIZE: usize = 25;
pub const ITEM_HISTORY_PAGE_SIZE: usize = 8;
pub const SUMMARY_CHARS: usize = 240;

pub struct WorkItemPage {
    pub items: Vec<WorkItemSummary>,
    pub next_before: Option<WorkItemId>,
}

#[derive(Default)]
pub struct HistoryPosition {
    pub turns_before: Option<TaskId>,
    pub merges_before: Option<TaskId>,
}

pub struct TurnPreview {
    pub task_id: TaskId,
    pub agent_id: AgentId,
    pub name: String,
    pub role: RolePreset,
    pub status: crate::domain::task::TaskLifecycleStatus,
    pub verdict: Option<crate::domain::agent::ReviewVerdict>,
    pub summary: String,
}

pub struct WorkItemTurn {
    pub name: String,
    pub role: RolePreset,
    pub cwd: PathBuf,
    pub worktree_branch: Option<String>,
    pub task: TaskRecord,
}

pub struct WorkItemMerge {
    pub task_id: TaskId,
    pub created_at: String,
    pub updated_at: String,
    pub agent_id: AgentId,
    pub strategy: MergeStrategy,
    pub status: MergeStatus,
}

pub enum MergeStatus {
    Pending,
    Succeeded { outcome: WorkspaceMergeOutcome },
    Failed { error: String },
    Interrupted { error: String },
}

pub struct WorkItemDetail {
    pub item: WorkItemSummary,
    pub description: String,
    pub resolution: Option<String>,
    pub turns: Vec<TurnPreview>,
    pub next_turns_before: Option<TaskId>,
    pub next_merges_before: Option<TaskId>,
    pub pending_interrupts: Vec<InterruptRecord>,
    pub merges: Vec<WorkItemMerge>,
}

pub trait WorkItemRepository: Send + Sync {
    fn create_work_item(
        &self,
        title: &str,
        description: &str,
        depends_on: &[WorkItemId],
    ) -> Result<WorkItemSummary, AppError>;
    fn list_work_items(
        &self,
        state: WorkItemState,
        ready_only: bool,
        before: Option<&WorkItemId>,
    ) -> Result<WorkItemPage, AppError>;
    fn get_work_item(
        &self,
        id: &WorkItemId,
        position: &HistoryPosition,
    ) -> Result<WorkItemDetail, AppError>;
    fn get_work_item_turn(&self, id: &WorkItemId, task: &TaskId) -> Result<WorkItemTurn, AppError>;
    fn update_work_item(
        &self,
        id: &WorkItemId,
        changes: WorkItemChanges,
    ) -> Result<WorkItemSummary, AppError>;

    /// Journal a linked Git operation before any worker or workspace is changed.
    fn begin_work_item_merge(
        &self,
        id: &WorkItemId,
        agent: &AgentId,
        strategy: MergeStrategy,
    ) -> Result<WorkItemMerge, AppError>;
    fn get_merge_attempt(&self, task: &TaskId) -> Result<Option<WorkItemMerge>, AppError>;
    fn finish_work_item_merge(
        &self,
        attempt: &TaskId,
        result: Result<&WorkspaceMergeOutcome, &AppError>,
    ) -> Result<(), AppError>;
}
