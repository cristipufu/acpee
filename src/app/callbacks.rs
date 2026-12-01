use super::workers::{LiveWorker, WorkerRegistry};
use crate::domain::agent::TranscriptEntry;
use crate::domain::ids::AgentId;
use crate::ports::error::AppError;
use crate::ports::repository::StateRepository;
use crate::ports::runtime::{
    IncomingPermissionRequest, PermissionOutcomeDecision, RuntimeEventSink,
};
use async_trait::async_trait;
use std::sync::Arc;

use super::permissions::PermissionService;
use super::turns::TurnService;
use std::sync::Weak;
pub(super) struct WorkerCallbacks {
    pub(super) registry: Weak<WorkerRegistry>,
    pub(super) permissions: Weak<PermissionService>,
    pub(super) turns: Weak<TurnService>,
    pub(super) repo: Arc<dyn StateRepository>,
}
impl WorkerCallbacks {
    fn update_activity(&self, agent: &AgentId, update: impl FnOnce(&mut LiveWorker)) {
        if let Some(registry) = self.registry.upgrade()
            && let Some(worker) = registry.workers().get_mut(agent)
        {
            update(worker);
            registry.events.activity(agent);
        }
    }
}
#[async_trait]
impl RuntimeEventSink for WorkerCallbacks {
    fn on_process_started(
        &self,
        agent: &AgentId,
        process: &crate::domain::agent::WorkerProcess,
    ) -> Result<(), AppError> {
        self.repo.record_process(agent, process)
    }

    fn on_process_reaped(&self, agent: &AgentId) -> Result<(), AppError> {
        self.repo.forget_process(agent)?;
        if let Some(registry) = self.registry.upgrade()
            && let Some(worker) = registry.workers().get_mut(agent)
        {
            worker.attachment.take();
        }
        Ok(())
    }

    fn on_transcript_entry(&self, agent: &AgentId, entry: TranscriptEntry) {
        self.update_activity(agent, |worker| {
            worker.activity.update(&entry);
            worker.transcript.push(entry);
        });
    }
    fn on_tool_updated(&self, agent: &AgentId, tool_id: &str, title: Option<&str>, finished: bool) {
        self.update_activity(agent, |worker| {
            worker.activity.update_tool(tool_id, title, finished)
        });
    }
    fn on_plan_updated(&self, agent: &AgentId, plan: String) {
        self.update_activity(agent, |worker| {
            worker.activity.update_plan(&plan);
            worker.latest_plan = Some(plan);
        });
    }
    async fn on_permission_request(
        &self,
        request: IncomingPermissionRequest,
    ) -> PermissionOutcomeDecision {
        match self.permissions.upgrade() {
            Some(permissions) => permissions.on_permission_request(request).await,
            None => PermissionOutcomeDecision::Cancelled,
        }
    }
    fn on_worker_exited(&self, agent: &AgentId, reason: Option<String>) {
        if let Some(turns) = self.turns.upgrade() {
            turns.on_worker_exited(agent, reason);
        }
    }
}
