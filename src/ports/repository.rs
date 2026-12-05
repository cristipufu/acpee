use crate::domain::agent::{AgentRecord, WorkerProcess};
use crate::domain::ids::{AgentId, InterruptId, TaskId};
use crate::domain::interrupt::InterruptRecord;
use crate::domain::task::{TaskRecord, TaskSummary};
use crate::ports::error::AppError;

/// Committed rows for a status poll, with counts across retained history.
pub struct StatusRecords {
    pub agents: Vec<AgentRecord>,
    pub tasks: Vec<TaskSummary>,
    pub pending_interrupts: Vec<InterruptRecord>,
    pub agent_count: usize,
    pub task_count: usize,
}

/// Restricts database reads to the current coordinator poll. Sequence bounds
/// are exclusive at the start and inclusive at the end.
pub struct WaitScope<'a> {
    pub agents: Option<&'a [AgentId]>,
    pub group: Option<&'a crate::domain::ids::GroupId>,
}
pub struct WaitPage {
    pub seq: u64,
    pub history_pruned: bool,
    pub has_more: bool,
    pub agents: Vec<AgentRecord>,
    pub tasks: Vec<TaskSummary>,
    pub pending: Vec<InterruptRecord>,
}

/// Durable persistence boundary backing stateless MCP requests.
pub trait StateRepository:
    super::work_items::WorkItemRepository + super::activity_feed::ActivityFeed
{
    fn forget_agent(&self, id: &AgentId) -> Result<(), AppError>;
    fn record_process(&self, agent: &AgentId, process: &WorkerProcess) -> Result<(), AppError>;
    fn forget_process(&self, agent: &AgentId) -> Result<(), AppError>;
    fn owned_processes(&self) -> Result<Vec<(AgentId, WorkerProcess)>, AppError>;

    fn upsert_agent(&self, record: &AgentRecord) -> Result<(), AppError>;
    fn get_agent(&self, id: &AgentId) -> Result<Option<AgentRecord>, AppError>;
    fn status_records(&self, all: bool) -> Result<StatusRecords, AppError>;
    fn list_agents(&self) -> Result<Vec<AgentRecord>, AppError>;

    /// Atomically publishes an agent and its active task with an optional interrupt change.
    fn save_turn_state(
        &self,
        agent: &AgentRecord,
        task: &TaskRecord,
        interrupt: Option<&InterruptRecord>,
    ) -> Result<(), AppError>;
    fn upsert_task(&self, record: &TaskRecord) -> Result<(), AppError>;
    fn get_task(&self, id: &TaskId) -> Result<Option<TaskRecord>, AppError>;
    fn list_tasks(&self) -> Result<Vec<TaskRecord>, AppError>;

    fn wait_page(
        &self,
        scope: &WaitScope<'_>,
        after: u64,
        head: u64,
        changed: &[(AgentId, u64)],
    ) -> Result<WaitPage, AppError>;
    fn list_task_summaries(&self, since_seq: Option<u64>) -> Result<Vec<TaskSummary>, AppError>;
    fn agent_tasks(
        &self,
        agent: &AgentId,
        task: Option<&TaskId>,
        limit: Option<u32>,
    ) -> Result<Vec<TaskRecord>, AppError>;

    fn upsert_interrupt(&self, record: &InterruptRecord) -> Result<(), AppError>;
    fn get_interrupt(&self, id: &InterruptId) -> Result<Option<InterruptRecord>, AppError>;
    fn list_pending_interrupts(&self) -> Result<Vec<InterruptRecord>, AppError>;

    /// Marks stale `spawning` / `running_turn` / `awaiting_interrupt` records left over from
    /// an unclean daemon crash as `failed` / `cancelled`, preserving saved worktree paths for recovery.
    fn reconcile_after_crash(&self, now_epoch_ms: i64) -> Result<usize, AppError>;

    /// Evicts terminal task records older than `cutoff_epoch_ms` to prevent unbounded database growth.
    fn prune_terminal_tasks_before(&self, cutoff_epoch_ms: i64) -> Result<usize, AppError>;
}
