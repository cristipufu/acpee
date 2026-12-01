use super::commands::*;
use super::workers::{WorkerRegistry, now_epoch_ms};
use crate::app::activity::WorkerActivity;
use crate::domain::agent::{AgentStatus, StructuredReport, TranscriptEntry, TranscriptKind};
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, TaskId};
use crate::domain::interrupt::InterruptRecord;
use crate::domain::task::{TaskLifecycleStatus, TaskRecord, TurnOutcome};
use crate::ports::error::AppError;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use super::permissions::PermissionService;
use super::status::StatusService;

pub struct TurnService {
    pub(super) registry: Arc<WorkerRegistry>,
    pub(super) permissions: Arc<PermissionService>,
    pub(super) status: Arc<StatusService>,
}
impl TurnService {
    pub async fn dispatch_prompts(
        self: &Arc<Self>,
        items: Vec<DispatchPromptItem>,
        wait_mode: DispatchWaitMode,
    ) -> Result<Vec<DispatchedTaskSummary>, AppError> {
        if items.is_empty() {
            return Err(DomainError::InvalidInput(
                "dispatch_prompts requires at least one item".into(),
            )
            .into());
        }

        let mut task_ids = Vec::with_capacity(items.len());
        let mut watched_agents = Vec::with_capacity(items.len());

        for item in items {
            let task_id = self.start_background_turn(&item.agent_id, item.prompt)?;
            watched_agents.push(item.agent_id);
            task_ids.push(task_id);
        }

        if wait_mode == DispatchWaitMode::UntilInterruptOrDone {
            let _ = self
                .status
                .await_events(
                    Some(watched_agents),
                    None,
                    WakeCondition::InterruptOrAllDone,
                    Duration::from_secs(300),
                )
                .await?;
        }

        let pending_by_agent: HashMap<AgentId, InterruptRecord> = self
            .registry
            .repo
            .list_pending_interrupts()?
            .into_iter()
            .map(|intr| (intr.agent_id.clone(), intr))
            .collect();

        let mut out = Vec::with_capacity(task_ids.len());
        for tid in task_ids {
            let task = self
                .registry
                .repo
                .get_task(&tid)?
                .ok_or(DomainError::TaskNotFound(tid))?;
            let pending_interrupt = pending_by_agent.get(&task.agent_id).cloned();
            out.push(DispatchedTaskSummary {
                task_id: task.id,
                agent_id: task.agent_id,
                status: task.status,
                outcome: task.outcome,
                pending_interrupt,
            });
        }
        Ok(out)
    }

    fn start_background_turn(
        self: &Arc<Self>,
        agent_id: &AgentId,
        prompt: String,
    ) -> Result<TaskId, AppError> {
        let now = now_epoch_ms();
        let task_id = TaskId::generate();

        let _lifecycle = self.registry.lifecycle();
        let task_record = TaskRecord {
            id: task_id.clone(),
            agent_id: agent_id.clone(),
            status: TaskLifecycleStatus::Working,
            prompt: prompt.clone(),
            outcome: None,
            error_message: None,
            created_at_epoch_ms: now,
            updated_at_epoch_ms: now,
        };
        let session = {
            let mut guard = self.registry.workers();
            let worker = guard
                .get_mut(agent_id)
                .ok_or_else(|| DomainError::AgentNotFound(agent_id.clone()))?;
            if matches!(
                worker.record.status(),
                AgentStatus::RunningTurn | AgentStatus::AwaitingInterrupt
            ) {
                return Err(DomainError::AgentBusy(agent_id.clone()).into());
            }
            let mut record = worker.record.clone();
            record.transition_to(AgentStatus::RunningTurn)?;
            self.registry
                .repo
                .save_turn_state(&record, &task_record, None)?;
            worker.record = record;
            worker.active_task_id = Some(task_id.clone());
            worker.latest_report = None;
            worker.latest_plan = None;
            worker.activity = WorkerActivity::default();

            worker.transcript.push(TranscriptEntry {
                kind: TranscriptKind::Prompt,
                text: prompt.clone(),
                timestamp_epoch_ms: now,
            });
            Arc::clone(&worker.session)
        };

        self.registry.events.transition(agent_id);

        let svc = Arc::clone(self);
        let agt_id = agent_id.clone();
        let t_id = task_id.clone();

        tokio::spawn(async move {
            let result = session.prompt(prompt).await;
            let failed = result.is_err();
            svc.finish_background_turn(&agt_id, &t_id, result);
            if failed && let Err(error) = session.shutdown().await {
                tracing::error!(%error, agent_id = %agt_id, "failed to reap worker after turn error");
            }
        });

        Ok(task_id)
    }

    fn finish_background_turn(
        &self,
        agent_id: &AgentId,
        task_id: &TaskId,
        result: Result<crate::ports::runtime::PromptTurnResult, AppError>,
    ) {
        let _guard = self.registry.lifecycle();
        if let Err(error) = self.complete_turn(agent_id, task_id, result) {
            tracing::error!(%agent_id, %task_id, %error, "could not settle turn");
        }
        self.registry.events.transition(agent_id);
    }

    fn complete_turn(
        &self,
        agent_id: &AgentId,
        task_id: &TaskId,
        result: Result<crate::ports::runtime::PromptTurnResult, AppError>,
    ) -> Result<(), AppError> {
        self.permissions.cancel_interrupts(agent_id)?;
        let mut task = self
            .registry
            .repo
            .get_task(task_id)?
            .ok_or_else(|| DomainError::TaskNotFound(task_id.clone()))?;
        let mut workers = self.registry.workers();
        let worker = workers.get_mut(agent_id);
        let next_status = if result.is_ok() {
            AgentStatus::Idle
        } else {
            AgentStatus::Failed
        };
        task.updated_at_epoch_ms = now_epoch_ms();
        match result {
            Ok(turn) => {
                let status = if turn.stop_reason == "cancelled" {
                    TaskLifecycleStatus::Cancelled
                } else {
                    TaskLifecycleStatus::Completed
                };
                task.status = task.status.transition_to(status)?;
                task.outcome = Some(TurnOutcome {
                    stop_reason: turn.stop_reason,
                    assistant_text: turn.assistant_text,
                    structured_report: worker.as_ref().and_then(|w| w.latest_report.clone()),
                });
            }
            Err(error) => {
                task.status = task.status.transition_to(TaskLifecycleStatus::Failed)?;
                task.error_message = Some(error.to_string());
            }
        }
        if let Some(w) = worker {
            let mut record = w.record.clone();
            if !record.status().is_terminal() {
                record.transition_to(next_status)?;
            }
            self.registry.repo.save_turn_state(&record, &task, None)?;
            w.record = record;
            w.activity.finish_turn();
            w.active_task_id = None;
        } else {
            self.registry.repo.upsert_task(&task)?;
        }
        Ok(())
    }

    pub async fn steer_or_cancel(
        &self,
        agent_id: &AgentId,
        op: SteerOperation,
        value: Option<String>,
    ) -> Result<(), AppError> {
        let session = {
            let guard = self.registry.workers();
            let worker = guard
                .get(agent_id)
                .ok_or_else(|| DomainError::AgentNotFound(agent_id.clone()))?;
            Arc::clone(&worker.session)
        };

        match op {
            SteerOperation::CancelTurn => {
                {
                    let _guard = self.registry.lifecycle();
                    self.permissions.cancel_interrupts(agent_id)?;
                }
                session.cancel_turn().await
            }
            SteerOperation::SetMode => {
                let mode = value.ok_or_else(|| {
                    DomainError::InvalidInput("`set_mode` requires a `value` parameter".into())
                })?;
                session.set_mode(mode).await
            }
            SteerOperation::SwitchModel => {
                let model = value.ok_or_else(|| {
                    DomainError::InvalidInput("`switch_model` requires a `value` parameter".into())
                })?;
                session.set_config_option("model".into(), model).await
            }
            SteerOperation::KillAgent => self.stop_worker(agent_id, false).await,
        }
    }

    pub(super) async fn stop_worker(
        &self,
        id: &AgentId,
        only_if_idle: bool,
    ) -> Result<(), AppError> {
        let worker = {
            let _guard = self.registry.lifecycle();
            let busy = self
                .registry
                .workers()
                .get(id)
                .is_some_and(|worker| worker.active_task_id.is_some());
            if only_if_idle && busy {
                return Err(DomainError::AgentBusy(id.clone()).into());
            }
            self.permissions.cancel_interrupts(id)?;
            self.registry.workers().remove(id)
        };
        if let Some(mut worker) = worker {
            if let Err(error) = worker.session.shutdown().await {
                // Keep both the session handle and its workspace attachment for a retry.
                if let Err(state_error) = self.end_session(&mut worker.record, AgentStatus::Failed)
                {
                    tracing::error!(%id, %state_error, "could not record failed shutdown");
                }
                self.registry.workers().insert(id.clone(), worker);
                self.registry.events.transition(id);
                return Err(error);
            }
            self.end_session(&mut worker.record, AgentStatus::Terminated)?;
        }
        self.registry.events.transition(id);
        Ok(())
    }

    pub fn submit_structured_output(
        &self,
        bearer_token: &str,
        report: StructuredReport,
    ) -> Result<(), AppError> {
        let agent_id = self.registry.authenticate_worker(bearer_token)?;
        let mut guard = self.registry.workers();
        let worker = guard
            .get_mut(&agent_id)
            .ok_or(DomainError::AgentNotFound(agent_id))?;
        worker.latest_report = Some(report);
        Ok(())
    }

    /// Gracefully terminates and reaps every live ACP subprocess managed by this daemon.
    pub async fn shutdown_all(&self) {
        let workers = {
            let _guard = self.registry.lifecycle();
            std::mem::take(&mut *self.registry.workers())
        };
        for (id, mut worker) in workers {
            {
                let _guard = self.registry.lifecycle();
                if let Err(error) = self.permissions.cancel_interrupts(&id) {
                    tracing::error!(%id, %error, "could not cancel pending interrupts during shutdown");
                }
                if let Err(error) = self.end_session(&mut worker.record, AgentStatus::Terminated) {
                    tracing::error!(%id, %error, "could not record worker shutdown");
                }
            }
            if let Err(error) = worker.session.shutdown().await {
                tracing::error!(%id, %error, "worker shutdown failed");
            }
        }
    }

    fn end_session(
        &self,
        record: &mut crate::domain::agent::AgentRecord,
        status: AgentStatus,
    ) -> Result<(), AppError> {
        if !record.status().is_terminal() {
            record.transition_to(status)?;
        }
        self.registry.repo.upsert_agent(record)
    }

    pub(super) fn on_worker_exited(&self, agent_id: &AgentId, reason: Option<String>) {
        let _guard = self.registry.lifecycle();
        if let Err(error) = self.permissions.cancel_interrupts(agent_id) {
            tracing::error!(%agent_id, %error, "could not cancel interrupts after worker exit");
        }
        if let Some(worker) = self.registry.workers().get_mut(agent_id)
            && !worker.record.status().is_terminal()
        {
            if let Some(msg) = reason {
                worker.transcript.push(TranscriptEntry {
                    kind: TranscriptKind::SystemNotice,
                    text: msg,
                    timestamp_epoch_ms: now_epoch_ms(),
                });
            }
            if let Err(error) = self.end_session(&mut worker.record, AgentStatus::Failed) {
                tracing::error!(%agent_id,%error,"could not record unexpected worker exit");
            }
            let session = Arc::clone(&worker.session);
            let id = agent_id.clone();
            tokio::spawn(async move {
                if let Err(error) = session.shutdown().await {
                    tracing::error!(%error, agent_id = %id, "failed to reap exited worker");
                }
            });
        }
        self.registry.events.transition(agent_id);
    }
}
