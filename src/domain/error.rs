use crate::ids::{AgentId, InterruptId, TaskId};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DomainError {
    #[error("agent `{0}` not found")]
    AgentNotFound(AgentId),

    #[error("task `{0}` not found")]
    TaskNotFound(TaskId),

    #[error("interrupt `{0}` not found")]
    InterruptNotFound(InterruptId),

    #[error("interrupt `{0}` has already been resolved or cancelled")]
    InterruptAlreadySettled(InterruptId),

    #[error("unknown harness profile `{0}`")]
    ProfileNotFound(String),

    #[error("invalid state transition for `{entity}` from `{from}` to `{to}`")]
    InvalidStateTransition {
        entity: &'static str,
        from: &'static str,
        to: &'static str,
    },

    #[error("unauthorized or missing worker capability token")]
    UnauthorizedWorker,

    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("agent `{0}` is currently busy running another turn")]
    AgentBusy(AgentId),
}
