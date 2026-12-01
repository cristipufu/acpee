use crate::ids::{AgentId, InterruptId};
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionChoice {
    pub option_id: String,
    pub label: String,
    pub kind: PermissionChoiceKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionChoiceKind {
    AllowOnce,
    AllowAlways,
    RejectOnce,
    RejectAlways,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterruptKind {
    /// Upstream Channel B: ACP `session/request_permission` relayed to the coordinator.
    PermissionRequest {
        tool_kind: String,
        title: String,
        target_path: Option<PathBuf>,

        additional_paths: Vec<PathBuf>,
        command_line: Option<String>,
        options: Vec<PermissionChoice>,
    },
    /// Upstream Channel A: Loopback `/mcp/worker` `ask_coordinator` call mid-turn.
    WorkerQuestion {
        question: String,

        choices: Vec<String>,
        context: Option<String>,
    },
}

impl InterruptKind {
    pub fn validate_resolution(
        &self,
        resolution: &InterruptResolution,
    ) -> Result<(), crate::error::DomainError> {
        match (self, resolution) {
            (
                Self::WorkerQuestion { .. },
                InterruptResolution::Answer { .. } | InterruptResolution::Reject { .. },
            ) => Ok(()),
            (Self::PermissionRequest { options, .. }, decision) => {
                decision.permission_choice(options).map(|_| ())
            }
            _ => Err(crate::error::DomainError::InvalidInput(
                "resolution does not apply to this interrupt type".into(),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InterruptStatus {
    Pending,
    Resolved,
    Cancelled,
}

impl InterruptStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Resolved => "resolved",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterruptResolution {
    AllowOnce,
    SelectOption { option_id: String },
    Reject { reason: Option<String> },
    Answer { text: String },
}

#[derive(Debug, Clone)]
pub struct InterruptRecord {
    pub id: InterruptId,
    pub agent_id: AgentId,
    pub kind: InterruptKind,
    pub status: InterruptStatus,
    pub resolution: Option<InterruptResolution>,
    pub created_at_epoch_ms: i64,
}

impl InterruptResolution {
    /// A rejection cancels the request when the harness offers no one-time denial.
    pub fn permission_choice<'a>(
        &self,
        options: &'a [PermissionChoice],
    ) -> Result<Option<&'a PermissionChoice>, crate::error::DomainError> {
        let choice = match self {
            Self::SelectOption { option_id } => {
                options.iter().find(|item| item.option_id == *option_id)
            }
            Self::AllowOnce => options
                .iter()
                .find(|item| item.kind == PermissionChoiceKind::AllowOnce),
            Self::Reject { .. } => {
                return Ok(options
                    .iter()
                    .find(|item| item.kind == PermissionChoiceKind::RejectOnce));
            }
            Self::Answer { .. } => {
                return Err(crate::error::DomainError::InvalidInput(
                    "a permission request requires a permission choice".into(),
                ));
            }
        };
        choice.map(Some).ok_or_else(|| {
            crate::error::DomainError::InvalidInput(
                "the harness did not offer that permission option".into(),
            )
        })
    }
}
