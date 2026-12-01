use super::commands::*;
use super::workers::WorkerRegistry;
use crate::app::views::{AgentCard, AgentInspection, AwaitEventsSnapshot};
use crate::domain::agent::AgentStatus;
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, GroupId};
use crate::ports::error::AppError;
use crate::ports::workspace::WorkspaceManager;
use std::collections::HashSet;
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
        let mut changes = self.registry.events.subscribe(activity);
        let baseline = since_seq.unwrap_or_else(|| *changes.borrow());
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            changes.borrow_and_update();
            let snapshot = self.snapshot(agent_ids.as_deref(), group_id.as_ref())?;
            let last = self
                .registry
                .events
                .last_for(snapshot.agents.iter().map(|a| &a.agent.info.id), activity);
            let changed = last > baseline && last <= snapshot.seq;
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
                _ => changed,
            };
            if ready || baseline > snapshot.seq || self.registry.events.predates_daemon(baseline) {
                return Ok(snapshot);
            }
            if tokio::time::timeout_at(deadline, changes.changed())
                .await
                .is_err()
            {
                let mut snapshot = self.snapshot(agent_ids.as_deref(), group_id.as_ref())?;
                snapshot.timed_out = true;
                return Ok(snapshot);
            }
        }
    }

    pub fn snapshot(
        &self,
        ids: Option<&[AgentId]>,
        group: Option<&GroupId>,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        let _guard = self.registry.lifecycle();
        let seq = *self.registry.events.subscribe(true).borrow();
        let records = self.registry.repo.list_agents()?;
        let watched: HashSet<_> = records
            .iter()
            .filter(|a| {
                ids.is_none_or(|ids| ids.contains(&a.info.id))
                    && group.is_none_or(|g| a.info.group_id.as_ref() == Some(g))
            })
            .map(|a| a.info.id.clone())
            .collect();
        let tasks = self
            .registry
            .repo
            .list_task_summaries()?
            .into_iter()
            .filter(|t| watched.contains(&t.agent_id))
            .collect();
        let pending_interrupts: Vec<_> = self
            .registry
            .repo
            .list_pending_interrupts()?
            .into_iter()
            .filter(|i| watched.contains(&i.agent_id))
            .collect();
        let workers = self.registry.workers();
        let agents = records
            .into_iter()
            .filter(|a| watched.contains(&a.info.id))
            .map(|agent| AgentCard {
                activity: workers
                    .get(&agent.info.id)
                    .map(|w| w.activity.preview().clone())
                    .unwrap_or_default(),
                pending_interrupt: pending_interrupts
                    .iter()
                    .find(|i| i.agent_id == agent.info.id)
                    .cloned(),
                agent,
            })
            .collect();
        Ok(AwaitEventsSnapshot {
            seq,
            timed_out: false,
            agents,
            tasks,
            pending_interrupts,
        })
    }

    pub async fn inspect_agent(
        &self,
        agent_id: &AgentId,
        transcript_limit: usize,
        include_files: bool,
    ) -> Result<AgentInspection, AppError> {
        let (record, activity, cwd, plan, latest_report, stderr_tail, transcript_tail) = {
            let guard = self.registry.workers();
            if let Some(worker) = guard.get(agent_id) {
                (
                    worker.record.clone(),
                    worker.activity.preview().clone(),
                    worker.workspace.cwd.clone(),
                    worker.latest_plan.clone(),
                    worker.latest_report.clone(),
                    worker.session.stderr_tail(),
                    worker
                        .transcript
                        .tail(transcript_limit)
                        .into_iter()
                        .cloned()
                        .collect(),
                )
            } else {
                let persisted = self
                    .registry
                    .repo
                    .get_agent(agent_id)?
                    .ok_or_else(|| DomainError::AgentNotFound(agent_id.clone()))?;
                let cwd = persisted.info.cwd.clone();
                (
                    persisted,
                    Default::default(),
                    cwd,
                    None,
                    None,
                    String::new(),
                    Vec::new(),
                )
            }
        };

        let files_changed = if include_files {
            self.workspaces.changed_files(&cwd).await?
        } else {
            None
        };

        let pending_interrupt = self
            .registry
            .repo
            .list_pending_interrupts()?
            .into_iter()
            .find(|i| i.agent_id == *agent_id);
        Ok(AgentInspection {
            activity,
            pending_interrupt,
            agent: record,
            files_changed,
            plan,
            latest_report,
            transcript_tail,
            stderr_tail,
            tasks: self.registry.repo.agent_tasks(agent_id)?,
        })
    }
}
