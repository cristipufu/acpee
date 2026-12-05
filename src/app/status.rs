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
        self.wait(
            agent_ids,
            group_id,
            wake_on,
            since_seq,
            timeout,
            WaitView::FullHistory,
        )
        .await
    }

    pub async fn wait(
        &self,
        agent_ids: Option<Vec<AgentId>>,
        group_id: Option<GroupId>,
        wake_on: WakeCondition,
        since_seq: Option<u64>,
        timeout: Duration,
        view: WaitView,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        let compact = view != WaitView::FullHistory;
        let activity = wake_on == WakeCondition::AnyActivity;
        let mut changes = self.registry.subscribe(activity);
        let baseline = since_seq.unwrap_or_else(|| *changes.borrow());
        let deadline = tokio::time::Instant::now() + timeout;
        let scope = crate::ports::repository::WaitScope {
            agents: agent_ids.as_deref(),
            group: group_id.as_ref(),
        };
        let read_snapshot = || match view {
            WaitView::FullHistory => self.registry.snapshot(scope.agents, scope.group, since_seq),
            WaitView::SinceCursor => self.registry.compact_snapshot(&scope, Some(baseline)),
            WaitView::ActiveBatch => self.registry.compact_snapshot(&scope, None),
        };
        loop {
            changes.borrow_and_update();
            let snapshot = read_snapshot()?;
            let cursor = self.registry.cursor_for(&snapshot, baseline, wake_on);
            let changed = cursor == EventCursor::Changed;
            let settled = snapshot
                .agents
                .iter()
                .all(|a| a.agent.status() == AgentStatus::Idle || a.agent.status().is_terminal());
            let settled = settled && snapshot.tasks.iter().all(|task| task.status.is_terminal());
            let needs_reply = !snapshot.pending_interrupts.is_empty();
            let ready = match wake_on {
                WakeCondition::InterruptOrAllDone => {
                    (compact && needs_reply)
                        || ((needs_reply || settled) && (since_seq.is_none() || changed))
                }
                WakeCondition::InterruptOrAnyDone => {
                    (compact && needs_reply)
                        || changed
                        || since_seq.is_none()
                            && (needs_reply
                                || snapshot
                                    .agents
                                    .iter()
                                    .any(|a| a.agent.status().is_terminal())
                                || snapshot.tasks.iter().any(|t| t.status.is_terminal()))
                }
                _ => changed,
            };
            if ready
                || snapshot.has_more
                || snapshot.resync_required
                || cursor == EventCursor::Expired
            {
                return Ok(snapshot);
            }
            if tokio::time::timeout_at(deadline, changes.changed())
                .await
                .is_err()
            {
                let mut snapshot = read_snapshot()?;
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
        self.inspect_turns(agent_id, transcript_limit, include_files, None, None)
            .await
    }

    pub async fn inspect_turns(
        &self,
        agent_id: &AgentId,
        transcript_limit: usize,
        include_files: bool,
        task_id: Option<&crate::domain::ids::TaskId>,
        task_limit: Option<u32>,
    ) -> Result<AgentInspection, AppError> {
        let mut inspection =
            self.registry
                .inspect(agent_id, transcript_limit, task_id, task_limit)?;
        if include_files {
            inspection.files_changed = self
                .workspaces
                .changed_files(&inspection.agent.info.cwd)
                .await?;
        }
        Ok(inspection)
    }
}
