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
    /// Upstream Channel B: ACP `session/request_permission` gated by Tier-2 Coordinator or Tier-3 Human.
    PermissionRequest {
        tool_kind: String,
        title: String,
        target_path: Option<PathBuf>,

        additional_paths: Vec<PathBuf>,
        command_line: Option<String>,
        escalation_reason: String,
        requires_human_elicitation: bool,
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
        human_confirmed: bool,
    ) -> Result<(), crate::error::DomainError> {
        use crate::error::DomainError;
        match (self, resolution) {
            (_, InterruptResolution::Reject { .. })
            | (Self::WorkerQuestion { .. }, InterruptResolution::Answer { .. }) => Ok(()),
            (
                Self::PermissionRequest {
                    requires_human_elicitation,
                    options,
                    ..
                },
                InterruptResolution::AllowOnce | InterruptResolution::AllowSession,
            ) => {
                if *requires_human_elicitation && !human_confirmed {
                    return Err(DomainError::InvalidInput(
                        "this permission requires host elicitation".into(),
                    ));
                }
                if !options
                    .iter()
                    .any(|option| option.kind == PermissionChoiceKind::AllowOnce)
                {
                    return Err(DomainError::InvalidInput(
                        "the harness did not offer a one-time approval option".into(),
                    ));
                }
                Ok(())
            }
            _ => Err(DomainError::InvalidInput(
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
    AllowSession,
    Reject { reason: Option<String> },
    Answer { text: String },
    EscalateToHuman { reason: Option<String> },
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
