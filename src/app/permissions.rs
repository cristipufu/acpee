use super::workers::{WorkerRegistry, now_epoch_ms};
use crate::domain::error::DomainError;
use crate::domain::ids::InterruptId;
use crate::domain::interrupt::{
    InterruptKind, InterruptRecord, InterruptResolution, InterruptStatus, PermissionChoice,
    PermissionChoiceKind,
};
use crate::domain::policy::{GateDecision, PermissionCheck, PermissionScope, evaluate_permission};
use crate::ports::error::AppError;
use crate::ports::runtime::{IncomingPermissionRequest, PermissionOutcomeDecision};
use std::sync::Arc;

pub struct PermissionService {
    pub(super) registry: Arc<WorkerRegistry>,
}
impl PermissionService {
    #[cfg(test)]
    pub(crate) fn pending_count(&self) -> usize {
        self.registry.pending_count()
    }

    pub fn resolve_interrupt(
        &self,
        interrupt_id: &InterruptId,
        resolution: InterruptResolution,
    ) -> Result<InterruptRecord, AppError> {
        self.registry
            .resolve_interrupt(interrupt_id, resolution, false)
    }

    pub fn pending_interrupt(&self, id: &InterruptId) -> Result<InterruptRecord, AppError> {
        self.registry.pending_interrupt(id)
    }

    pub(crate) fn require_human(&self, id: &InterruptId) -> Result<InterruptRecord, AppError> {
        self.registry.require_human(id)
    }

    pub(crate) fn resolve_human_permission(
        &self,
        id: &InterruptId,
        approved: bool,
    ) -> Result<InterruptRecord, AppError> {
        let decision = if approved {
            InterruptResolution::AllowOnce
        } else {
            InterruptResolution::Reject {
                reason: Some("human declined permission".into()),
            }
        };
        self.registry.resolve_interrupt(id, decision, true)
    }

    pub async fn ask_coordinator(
        &self,
        bearer_token: &str,
        question: String,
        choices: Vec<String>,
        context: Option<String>,
    ) -> Result<String, AppError> {
        let agent_id = self.registry.authenticate_worker(bearer_token)?;
        let interrupt_id = InterruptId::generate();
        let record = InterruptRecord {
            id: interrupt_id.clone(),
            agent_id: agent_id.clone(),
            kind: InterruptKind::WorkerQuestion {
                question,
                choices,
                context,
            },
            status: InterruptStatus::Pending,
            resolution: None,
            created_at_epoch_ms: now_epoch_ms(),
        };

        match self.registry.wait_for_interrupt(&record).await? {
            Some(InterruptResolution::Answer { text }) => Ok(text),
            Some(InterruptResolution::Reject { reason }) => Err(AppError::Runtime(
                reason.unwrap_or_else(|| "coordinator declined question".into()),
            )),
            Some(_) => Err(DomainError::InvalidInput(
                "question requires an answer or rejection".into(),
            )
            .into()),
            None => Err(AppError::Runtime(
                "question cancelled before coordinator responded".into(),
            )),
        }
    }

    pub(super) async fn on_permission_request(
        &self,
        request: IncomingPermissionRequest,
    ) -> PermissionOutcomeDecision {
        let Some((role, cwd)) = self.registry.permission_context(&request.agent_id) else {
            return PermissionOutcomeDecision::Cancelled;
        };
        let check = |path| {
            evaluate_permission(&PermissionCheck {
                role,
                worktree_root: &cwd,
                tool_kind: &request.tool_kind,
                target_path: path,
                command_line: request.command_line.as_deref(),
            })
        };
        let decision = request
            .target_paths
            .iter()
            .map(|p| check(Some(p.as_path())))
            .max_by_key(|decision| match decision {
                GateDecision::AllowOnce => 0,
                GateDecision::EscalateToCoordinator { .. } => 1,
                GateDecision::EscalateToHuman { .. } => 2,
                GateDecision::Reject { .. } => 3,
            })
            .unwrap_or_else(|| check(None));
        let scope = PermissionScope::new(
            &cwd,
            &request.tool_kind,
            &request.target_paths,
            request.command_line.as_deref(),
        );
        if matches!(decision, GateDecision::EscalateToCoordinator { .. })
            && scope
                .as_ref()
                .is_some_and(|s| self.registry.has_approval(&request.agent_id, s))
        {
            return choose_once(&request.options, true);
        }
        let (escalation_reason, requires_human) = match decision {
            GateDecision::AllowOnce => return choose_once(&request.options, true),
            GateDecision::Reject { .. } => return choose_once(&request.options, false),
            GateDecision::EscalateToCoordinator { reason } => (reason, false),
            GateDecision::EscalateToHuman { reason } => (reason, true),
        };

        let interrupt_id = InterruptId::generate();
        let record = InterruptRecord {
            id: interrupt_id.clone(),
            agent_id: request.agent_id.clone(),
            kind: InterruptKind::PermissionRequest {
                tool_kind: request.tool_kind,
                title: request.title,
                target_path: request.target_paths.first().cloned(),
                additional_paths: request.target_paths.into_iter().skip(1).collect(),
                command_line: request.command_line,
                escalation_reason,
                requires_human_elicitation: requires_human,
                options: request.options.clone(),
            },
            status: InterruptStatus::Pending,
            resolution: None,
            created_at_epoch_ms: now_epoch_ms(),
        };

        match self.registry.wait_for_interrupt(&record).await {
            Ok(Some(InterruptResolution::AllowSession)) => {
                let outcome = choose_once(&request.options, true);
                if matches!(outcome, PermissionOutcomeDecision::SelectedOption { .. })
                    && let Some(scope) = scope
                {
                    self.registry.remember_approval(&request.agent_id, scope);
                }
                outcome
            }
            Ok(Some(InterruptResolution::AllowOnce)) => choose_once(&request.options, true),
            Ok(Some(InterruptResolution::Reject { .. })) => choose_once(&request.options, false),
            _ => PermissionOutcomeDecision::Cancelled,
        }
    }
}
fn choose_once(options: &[PermissionChoice], allow: bool) -> PermissionOutcomeDecision {
    let kind = if allow {
        PermissionChoiceKind::AllowOnce
    } else {
        PermissionChoiceKind::RejectOnce
    };
    options
        .iter()
        .find(|o| o.kind == kind)
        .map_or(PermissionOutcomeDecision::Cancelled, |o| {
            PermissionOutcomeDecision::SelectedOption {
                option_id: o.option_id.clone(),
            }
        })
}
