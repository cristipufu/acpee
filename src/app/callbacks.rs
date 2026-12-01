use super::workers::WorkerRegistry;
use crate::domain::agent::{ModelSelection, TranscriptEntry};
use crate::domain::ids::AgentId;
use crate::ports::error::AppError;
use crate::ports::repository::StateRepository;
use crate::ports::runtime::{
    IncomingPermissionRequest, PermissionOutcomeDecision, RuntimeEventSink,
};
use async_trait::async_trait;
use std::sync::Arc;

use super::permissions::PermissionService;
use std::sync::Weak;
pub(super) struct WorkerCallbacks {
    registry: Weak<WorkerRegistry>,
    permissions: Weak<PermissionService>,
    // Reaping can finish after the live registry is gone. Keep durable process ownership available.
    repo: Arc<dyn StateRepository>,
}
impl WorkerCallbacks {
    pub(super) fn new(
        registry: &Arc<WorkerRegistry>,
        permissions: &Arc<PermissionService>,
        repo: Arc<dyn StateRepository>,
    ) -> Self {
        Self {
            registry: Arc::downgrade(registry),
            permissions: Arc::downgrade(permissions),
            repo,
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
        if let Some(registry) = self.registry.upgrade() {
            registry.release_attachment(agent);
        }
        Ok(())
    }

    fn on_selection_changed(&self, agent: &AgentId, selection: &ModelSelection) {
        if let Some(registry) = self.registry.upgrade()
            && let Err(error) = registry.update_selection(agent, selection)
        {
            tracing::error!(%agent, %error, "could not save worker model selection");
        }
    }

    fn on_transcript_entry(&self, agent: &AgentId, entry: TranscriptEntry) {
        if let Some(registry) = self.registry.upgrade() {
            registry.note_transcript(agent, entry);
        }
    }
    fn on_tool_updated(&self, agent: &AgentId, tool_id: &str, title: Option<&str>, finished: bool) {
        if let Some(registry) = self.registry.upgrade() {
            registry.note_tool(agent, tool_id, title, finished);
        }
    }
    fn on_plan_updated(&self, agent: &AgentId, plan: String) {
        if let Some(registry) = self.registry.upgrade() {
            registry.note_plan(agent, plan);
        }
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
        if let Some(registry) = self.registry.upgrade() {
            registry.note_exit(agent, reason);
        }
    }
}
