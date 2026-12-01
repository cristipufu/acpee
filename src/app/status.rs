use super::commands::*;
use super::events::EventCursor;
use super::workers::WorkerRegistry;
use crate::app::views::{AgentInspection, AwaitEventsSnapshot};
use crate::domain::agent::AgentStatus;
use crate::domain::ids::{AgentId, GroupId};
use crate::ports::error::AppError;
use crate::ports::workspace::WorkspaceManager;
use std::sync::Arc;
use std::time::Duration;

pub struct StatusService {
    pub(super) registry: Arc<WorkerRegistry>,
    pub(super) workspaces: Arc<dyn WorkspaceManager>,
}
impl StatusService {
    pub async fn await_events(
        &self,
        agent_ids: Option<Vec<AgentId>>,
        group_id: Option<GroupId>,
        wake_on: WakeCondition,
        timeout: Duration,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        self.await_since(agent_ids, group_id, wake_on, None, timeout)
            .await
    }

    pub async fn await_since(
        &self,
        agent_ids: Option<Vec<AgentId>>,
        group_id: Option<GroupId>,
        wake_on: WakeCondition,
        since_seq: Option<u64>,
        timeout: Duration,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        let activity = wake_on == WakeCondition::AnyActivity;
        let mut changes = self.registry.subscribe(activity);
        let baseline = since_seq.unwrap_or_else(|| *changes.borrow());
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            changes.borrow_and_update();
            let snapshot =
                self.registry
                    .snapshot(agent_ids.as_deref(), group_id.as_ref(), since_seq)?;
            let cursor = self.registry.cursor_for(&snapshot, baseline, wake_on);
            let changed = cursor == EventCursor::Changed;
            let settled = snapshot
                .agents
                .iter()
                .all(|a| a.agent.status() == AgentStatus::Idle || a.agent.status().is_terminal());
            let settled = settled && snapshot.tasks.iter().all(|task| task.status.is_terminal());
            let ready = match wake_on {
                WakeCondition::InterruptOrAllDone => {
                    (!snapshot.pending_interrupts.is_empty() || settled)
                        && (since_seq.is_none() || changed)
                }
                WakeCondition::InterruptOrAnyDone => {
                    changed
                        || since_seq.is_none()
                            && (!snapshot.pending_interrupts.is_empty()
                                || snapshot
                                    .agents
                                    .iter()
                                    .any(|a| a.agent.status().is_terminal())
                                || snapshot.tasks.iter().any(|t| t.status.is_terminal()))
                }
                _ => changed,
            };
            if ready || cursor == EventCursor::Expired {
                return Ok(snapshot);
            }
            if tokio::time::timeout_at(deadline, changes.changed())
                .await
                .is_err()
            {
                let mut snapshot =
                    self.registry
                        .snapshot(agent_ids.as_deref(), group_id.as_ref(), since_seq)?;
                snapshot.timed_out = true;
                return Ok(snapshot);
            }
        }
    }

    pub fn status_snapshot(
        &self,
        all: bool,
    ) -> Result<crate::app::views::StatusSnapshot, AppError> {
        self.registry.status_snapshot(all)
    }

    pub fn snapshot(
        &self,
        ids: Option<&[AgentId]>,
        group: Option<&GroupId>,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        self.registry.snapshot(ids, group, None)
    }

    pub async fn inspect_agent(
        &self,
        agent_id: &AgentId,
        transcript_limit: usize,
        include_files: bool,
    ) -> Result<AgentInspection, AppError> {
        let mut inspection = self.registry.inspect(agent_id, transcript_limit)?;
        if include_files {
            inspection.files_changed = self
                .workspaces
                .changed_files(&inspection.agent.info.cwd)
                .await?;
        }
        Ok(inspection)
    }
}
