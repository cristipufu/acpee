use super::commands::*;
use super::status::StatusService;
use super::workers::WorkerRegistry;
use crate::domain::agent::StructuredReport;
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, TaskId};
use crate::ports::error::AppError;
use std::sync::Arc;
use std::time::Duration;

pub struct TurnService {
    pub(super) registry: Arc<WorkerRegistry>,
    pub(super) status: Arc<StatusService>,
}
impl TurnService {
    pub async fn dispatch_prompts(
        &self,
        items: Vec<DispatchPromptItem>,
        wait_mode: DispatchWaitMode,
    ) -> Result<Vec<DispatchedTaskSummary>, AppError> {
        if items.is_empty() {
            return Err(DomainError::InvalidInput(
                "dispatch_prompts requires at least one item".into(),
            )
            .into());
        }

        let wait_seq = *self.registry.subscribe(true).borrow();
        let mut task_ids = Vec::with_capacity(items.len());
        let mut watched_agents = Vec::with_capacity(items.len());

        for item in items {
            let task_id = self.start_background_turn(&item.agent_id, item.prompt, item.work_item_id)
                .map_err(|error| {
                    if task_ids.is_empty() {
                        return error;
                    }
                    let started = task_ids.iter().map(TaskId::as_str).collect::<Vec<_>>().join(", ");
                    AppError::Runtime(format!("dispatch failed for {}: {error}. Already started tasks: {started}. Remaining assignments were skipped.", item.agent_id))
                })?;
            watched_agents.push(item.agent_id);
            task_ids.push(task_id);
        }

        if wait_mode == DispatchWaitMode::UntilInterruptOrDone {
            let _ = self
                .status
                .wait(
                    Some(watched_agents),
                    None,
                    WakeCondition::InterruptOrAllDone,
                    None,
                    Duration::from_secs(300),
                    WaitView::ActiveBatch,
                )
                .await?;
        }

        self.registry.dispatched_tasks(task_ids, wait_seq)
    }

    fn start_background_turn(
        &self,
        agent_id: &AgentId,
        prompt: String,
        work_item_id: Option<crate::domain::ids::WorkItemId>,
    ) -> Result<TaskId, AppError> {
        let (task_id, session) = self.registry.begin_turn(agent_id, &prompt, work_item_id)?;
        let registry = self.registry.clone();
        let id = agent_id.clone();
        let task = task_id.clone();
        tokio::spawn(async move {
            let result = session.prompt(prompt).await;
            let failed = result.is_err();
            if let Err(error) = registry.complete_turn(&id, &task, result) {
                tracing::error!(%id, %task, %error, "could not settle turn");
            }
            if failed && let Err(error) = session.shutdown().await {
                tracing::error!(%error, agent_id = %id, "failed to reap worker after turn error");
            }
        });

        Ok(task_id)
    }

    pub async fn steer_or_cancel(
        &self,
        agent_id: &AgentId,
        op: SteerOperation,
        value: Option<String>,
    ) -> Result<(), AppError> {
        match op {
            SteerOperation::CancelTurn => self.registry.cancel_turn(agent_id).await,
            SteerOperation::SetMode => {
                let session = self.registry.session(agent_id)?;
                let mode = value.ok_or_else(|| {
                    DomainError::InvalidInput("`set_mode` requires a `value` parameter".into())
                })?;
                session.set_mode(mode).await
            }
            SteerOperation::SwitchModel => {
                let session = self.registry.session(agent_id)?;
                let model = value.ok_or_else(|| {
                    DomainError::InvalidInput("`switch_model` requires a `value` parameter".into())
                })?;
                session.set_config_option("model".into(), model).await
            }
            SteerOperation::KillAgent => self.registry.kill(agent_id).await,
        }
    }

    pub fn submit_structured_output(
        &self,
        bearer_token: &str,
        report: StructuredReport,
    ) -> Result<(), AppError> {
        self.registry.store_report(bearer_token, report)
    }

    pub async fn shutdown_all(&self) {
        self.registry.shutdown_all().await;
    }
}
