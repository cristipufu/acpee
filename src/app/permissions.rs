use super::workers::{WorkerRegistry, now_epoch_ms};
use crate::app::reactor::InterruptReactor;
use crate::domain::agent::AgentStatus;
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, InterruptId};
use crate::domain::interrupt::{
    InterruptKind, InterruptRecord, InterruptResolution, InterruptStatus, PermissionChoice,
    PermissionChoiceKind,
};
use crate::domain::policy::{GateDecision, PermissionCheck, PermissionScope, evaluate_permission};
use crate::domain::task::TaskLifecycleStatus;
use crate::ports::error::AppError;
use crate::ports::runtime::{IncomingPermissionRequest, PermissionOutcomeDecision};
use std::sync::Arc;

pub struct PermissionService {
    pub(super) registry: Arc<WorkerRegistry>,
    pub(super) reactor: Arc<InterruptReactor>,
}
impl PermissionService {
    #[cfg(test)]
    pub(crate) fn pending_count(&self) -> usize {
        self.reactor.pending_count()
    }

    pub fn resolve_interrupt(
        &self,
        interrupt_id: &InterruptId,
        resolution: InterruptResolution,
    ) -> Result<InterruptRecord, AppError> {
        self.settle_interrupt(interrupt_id, resolution, false)
    }

    pub fn pending_interrupt(&self, id: &InterruptId) -> Result<InterruptRecord, AppError> {
        let record = self
            .registry
            .repo
            .get_interrupt(id)?
            .ok_or_else(|| DomainError::InterruptNotFound(id.clone()))?;
        if record.status != InterruptStatus::Pending {
            return Err(DomainError::InterruptAlreadySettled(id.clone()).into());
        }
        Ok(record)
    }

    pub(crate) fn require_human(&self, id: &InterruptId) -> Result<InterruptRecord, AppError> {
        let _guard = self.registry.lifecycle();
        let mut record = self.pending_interrupt(id)?;
        let InterruptKind::PermissionRequest {
            requires_human_elicitation,
            ..
        } = &mut record.kind
        else {
            return Err(
                DomainError::InvalidInput("only a permission can be escalated".into()).into(),
            );
        };
        *requires_human_elicitation = true;
        self.registry.repo.upsert_interrupt(&record)?;
        self.registry.events.transition(&record.agent_id);
        Ok(record)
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
        self.settle_interrupt(id, decision, true)
    }

    fn settle_interrupt(
        &self,
        interrupt_id: &InterruptId,
        resolution: InterruptResolution,
        human: bool,
    ) -> Result<InterruptRecord, AppError> {
        let _lifecycle = self.registry.lifecycle();
        let mut record = self.pending_interrupt(interrupt_id)?;
        record.kind.validate_resolution(&resolution, human)?;

        record.status = InterruptStatus::Resolved;
        record.resolution = Some(resolution.clone());
        self.save_interrupt_state(&record)?;
        self.reactor.resolve(interrupt_id, resolution)?;
        self.registry.events.transition(&record.agent_id);
        Ok(record)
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

        match self.wait_for_interrupt(&record).await? {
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

    async fn wait_for_interrupt(
        &self,
        record: &InterruptRecord,
    ) -> Result<Option<InterruptResolution>, AppError> {
        let ticket = {
            let _guard = self.registry.lifecycle();
            let ticket = self
                .reactor
                .register_waiter(record.id.clone(), record.agent_id.clone());
            self.save_interrupt_state(record)?;
            self.registry.events.transition(&record.agent_id);
            ticket
        };
        let _cleanup = PendingRecordGuard {
            service: self,
            record,
        };
        Ok(ticket.wait().await)
    }

    fn save_interrupt_state(&self, interrupt: &InterruptRecord) -> Result<(), AppError> {
        let id = &interrupt.agent_id;
        let mut workers = self.registry.workers();
        let worker = workers
            .get_mut(id)
            .ok_or_else(|| DomainError::AgentNotFound(id.clone()))?;
        let task_id = worker
            .active_task_id
            .as_ref()
            .ok_or_else(|| DomainError::InvalidInput("worker has no active turn".into()))?;
        let mut task = self
            .registry
            .repo
            .get_task(task_id)?
            .ok_or_else(|| DomainError::TaskNotFound(task_id.clone()))?;
        let waiting = interrupt.status == InterruptStatus::Pending
            || self
                .registry
                .repo
                .list_pending_interrupts()?
                .iter()
                .any(|other| other.agent_id == *id && other.id != interrupt.id);
        let (agent_status, task_status) = if waiting {
            (
                AgentStatus::AwaitingInterrupt,
                TaskLifecycleStatus::InputRequired,
            )
        } else {
            (AgentStatus::RunningTurn, TaskLifecycleStatus::Working)
        };
        let mut record = worker.record.clone();
        record.transition_to(agent_status)?;
        task.status = task.status.transition_to(task_status)?;
        task.updated_at_epoch_ms = now_epoch_ms();
        self.registry
            .repo
            .save_turn_state(&record, &task, Some(interrupt))?;
        worker.record = record;
        Ok(())
    }

    pub(super) fn cancel_interrupts(&self, agent_id: &AgentId) -> Result<(), AppError> {
        for id in self.reactor.cancel_all_for_agent(agent_id) {
            if let Some(mut pending) = self.registry.repo.get_interrupt(&id)? {
                pending.status = InterruptStatus::Cancelled;
                self.registry.repo.upsert_interrupt(&pending)?;
            }
        }
        Ok(())
    }

    pub(super) async fn on_permission_request(
        &self,
        request: IncomingPermissionRequest,
    ) -> PermissionOutcomeDecision {
        let decision;
        let scope;
        {
            let workers = self.registry.workers();
            let Some(w) = workers.get(&request.agent_id) else {
                return PermissionOutcomeDecision::Cancelled;
            };
            let check = |path| {
                evaluate_permission(&PermissionCheck {
                    role: w.record.info.role,
                    worktree_root: &w.workspace.cwd,
                    tool_kind: &request.tool_kind,
                    target_path: path,
                    command_line: request.command_line.as_deref(),
                })
            };
            decision = request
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
            scope = PermissionScope::new(
                &w.workspace.cwd,
                &request.tool_kind,
                &request.target_paths,
                request.command_line.as_deref(),
            );
            if matches!(decision, GateDecision::EscalateToCoordinator { .. })
                && scope.as_ref().is_some_and(|s| w.approvals.contains(s))
            {
                return choose_once(&request.options, true);
            }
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

        match self.wait_for_interrupt(&record).await {
            Ok(Some(InterruptResolution::AllowSession)) => {
                let outcome = choose_once(&request.options, true);
                if matches!(outcome, PermissionOutcomeDecision::SelectedOption { .. })
                    && let Some(scope) = scope
                    && let Some(worker) = self.registry.workers().get_mut(&request.agent_id)
                {
                    worker.approvals.insert(scope);
                }
                outcome
            }
            Ok(Some(InterruptResolution::AllowOnce)) => choose_once(&request.options, true),
            Ok(Some(InterruptResolution::Reject { .. })) => choose_once(&request.options, false),
            _ => PermissionOutcomeDecision::Cancelled,
        }
    }
}
struct PendingRecordGuard<'a> {
    service: &'a PermissionService,
    record: &'a InterruptRecord,
}

impl Drop for PendingRecordGuard<'_> {
    fn drop(&mut self) {
        let _guard = self.service.registry.lifecycle();
        if let Ok(mut record) = self.service.pending_interrupt(&self.record.id) {
            record.status = InterruptStatus::Cancelled;
            if let Err(error) = self.service.save_interrupt_state(&record) {
                tracing::warn!(%error, "interrupted waiter lost its active turn");
                let _ = self.service.registry.repo.upsert_interrupt(&record);
            }
            self.service.registry.events.transition(&record.agent_id);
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
