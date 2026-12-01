use super::workers::{WorkerRegistry, now_epoch_ms};
use crate::domain::error::DomainError;
use crate::domain::ids::InterruptId;
use crate::domain::interrupt::{
    InterruptKind, InterruptRecord, InterruptResolution, InterruptStatus,
};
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
        self.registry.resolve_interrupt(interrupt_id, resolution)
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
                options: request.options.clone(),
            },
            status: InterruptStatus::Pending,
            resolution: None,
            created_at_epoch_ms: now_epoch_ms(),
        };

        let Ok(Some(resolution)) = self.registry.wait_for_interrupt(&record).await else {
            return PermissionOutcomeDecision::Cancelled;
        };
        match resolution.permission_choice(&request.options) {
            Ok(Some(choice)) => PermissionOutcomeDecision::SelectedOption {
                option_id: choice.option_id.clone(),
            },
            _ => PermissionOutcomeDecision::Cancelled,
        }
    }
}
