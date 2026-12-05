use crate::domain::agent::{RolePreset, WorkspaceMode};
use crate::domain::ids::{AgentId, GroupId, TaskId};
use crate::domain::interrupt::InterruptRecord;
use crate::domain::task::{TaskLifecycleStatus, TurnOutcome};
use crate::ports::workspace::SeedReport;
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct OrchestratorConfig {
    pub daemon_base_url: String,
    pub acpee_executable: PathBuf,
}

/// Specification for a single ACP worker session to launch via `spawn_agents`.
#[derive(Debug, Clone)]
pub struct SpawnAgentRequest {
    pub name: String,
    pub profile: String,
    pub role: RolePreset,
    pub repo_root: Option<PathBuf>,
    pub workspace_path: Option<PathBuf>,
    pub copy_ignored: Option<Vec<String>>,
    pub worktree_of: Option<AgentId>,
    pub workspace_mode: Option<WorkspaceMode>,
    pub group_id: Option<GroupId>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub system_prompt: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SpawnedAgentSummary {
    pub agent_id: AgentId,
    pub name: String,
    pub profile: String,
    pub role: RolePreset,
    pub workspace_mode: WorkspaceMode,
    pub cwd: PathBuf,
    pub worktree_branch: Option<String>,
    pub acp_session_id: String,
    pub seed: SeedReport,
}

/// Ordered batch result. Successful entries retain their original JSON fields.
#[derive(Debug, Clone)]
pub enum SpawnResult {
    Spawned(SpawnedAgentSummary),
    Failed {
        name: String,
        profile: String,
        error: String,
        seed: SeedReport,
    },
}

/// Prompt assignment dispatched to an existing spawned worker via `dispatch_prompts`.
#[derive(Debug, Clone)]
pub struct DispatchPromptItem {
    pub work_item_id: Option<crate::domain::ids::WorkItemId>,
    pub agent_id: AgentId,
    pub prompt: String,
}

/// Controls whether `dispatch_prompts` returns task handles immediately or blocks for single-agent turns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DispatchWaitMode {
    #[default]
    Async,
    UntilInterruptOrDone,
}

#[derive(Debug, Clone)]
pub struct DispatchedTaskSummary {
    pub wait_seq: u64,
    pub work_item_id: Option<crate::domain::ids::WorkItemId>,
    pub task_id: TaskId,
    pub agent_id: AgentId,
    pub status: TaskLifecycleStatus,
    pub outcome: Option<TurnOutcome>,
    pub pending_interrupt: Option<InterruptRecord>,
}

/// Wakeup policy controlling when `await_events` returns to the Coordinator.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WakeCondition {
    InterruptOrAllDone,
    InterruptOrAnyDone,
    #[default]
    AnyEvent,
    AnyActivity,
}

/// Mid-session lifecycle or configuration control action executed by `steer_or_cancel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SteerOperation {
    CancelTurn,
    SetMode,
    SwitchModel,
    KillAgent,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WaitView {
    FullHistory,
    SinceCursor,
    /// Internal dispatch barrier. Only unfinished work can hold the batch open.
    ActiveBatch,
}
