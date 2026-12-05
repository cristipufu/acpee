use crate::domain::agent::{AgentRecord, StructuredReport, TranscriptEntry};
use crate::domain::interrupt::InterruptRecord;
use crate::domain::task::{TaskRecord, TaskSummary};

#[derive(Debug, Clone)]
pub struct AwaitEventsSnapshot {
    pub timed_out: bool,
    pub has_more: bool,
    pub resync_required: bool,
    pub seq: u64,
    pub agents: Vec<AgentCard>,
    pub tasks: Vec<TaskSummary>,
    pub pending_interrupts: Vec<InterruptRecord>,
}

pub struct StatusSnapshot {
    pub snapshot: AwaitEventsSnapshot,
    pub agent_count: usize,
    pub task_count: usize,
}

#[derive(Debug, Clone)]
pub struct AgentCard {
    pub agent: AgentRecord,

    pub activity: ActivityPreview,
    pub pending_interrupt: Option<InterruptRecord>,
}

pub(super) const PREVIEW_CHARS: usize = 180;

#[derive(Debug, Default, Clone)]
pub struct ActivityPreview {
    pub last_thought: Option<String>,
    pub last_assistant_line: Option<String>,
    pub current_tool_title: Option<String>,
    pub plan_summary: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AgentInspection {
    pub activity: ActivityPreview,
    pub pending_interrupt: Option<InterruptRecord>,
    pub agent: AgentRecord,
    pub files_changed: Option<Vec<String>>,
    pub plan: Option<String>,
    pub latest_report: Option<StructuredReport>,
    pub stderr_tail: String,
    pub transcript_tail: Vec<TranscriptEntry>,
    pub tasks: Vec<TaskRecord>,
}
