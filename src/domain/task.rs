use crate::agent::StructuredReport;
use crate::error::DomainError;
use crate::ids::{AgentId, TaskId};

pub const PROMPT_PREVIEW_CHARS: i64 = 180;

/// Task lifecycle aligned with MCP `io.modelcontextprotocol/tasks` (`SEP-2663`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskLifecycleStatus {
    Working,
    InputRequired,
    Completed,
    Failed,
    Cancelled,
}

impl TaskLifecycleStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::InputRequired => "input_required",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn transition_to(self, next: Self) -> Result<Self, DomainError> {
        if self.is_terminal() && next != self {
            return Err(DomainError::InvalidStateTransition {
                entity: "task",
                from: self.as_str(),
                to: next.as_str(),
            });
        }
        Ok(next)
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

#[derive(Debug, Clone)]
pub struct TurnOutcome {
    pub stop_reason: String,
    pub assistant_text: String,
    pub structured_report: Option<StructuredReport>,
}

#[derive(Debug, Clone)]
pub struct TaskRecord {
    pub settled_seq: Option<u64>,
    pub id: TaskId,
    pub agent_id: AgentId,
    pub work_item_id: Option<crate::ids::WorkItemId>,
    pub status: TaskLifecycleStatus,
    pub prompt: String,
    pub outcome: Option<TurnOutcome>,
    pub error_message: Option<String>,
    pub created_at_epoch_ms: i64,
    pub updated_at_epoch_ms: i64,
}

#[derive(Debug, Clone)]
pub struct TaskSummary {
    pub id: TaskId,
    pub agent_id: AgentId,
    pub work_item_id: Option<crate::ids::WorkItemId>,
    pub status: TaskLifecycleStatus,
    pub detail: TaskDetail,
}

#[derive(Debug, Clone)]
pub enum TaskDetail {
    Brief {
        summary: String,
        verdict: Option<crate::agent::ReviewVerdict>,
    },
    Historical {
        outcome_chars: usize,
    },
    Full {
        prompt_preview: String,
        outcome: Option<TurnOutcome>,
        error_message: Option<String>,
        created_at_epoch_ms: i64,
        updated_at_epoch_ms: i64,
    },
}
