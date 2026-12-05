mod history;
#[cfg(test)]
mod tests;

use super::activity::{MAX_TRANSCRIPT_BYTES, MAX_TRANSCRIPT_ITEMS, WorkerActivity};
use super::commands::DispatchedTaskSummary;
use super::events::{EventClock, EventCursor};
use super::reactor::{InterruptReactor, PendingInterruptTicket};
use super::views::{ActivityPreview, AgentInspection, AwaitEventsSnapshot, StatusSnapshot};
use crate::domain::agent::{
    AgentInfo, AgentRecord, AgentStatus, ModelSelection, StructuredReport, TranscriptEntry,
    TranscriptKind,
};
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, GroupId, InterruptId, TaskId, WorkerToken};
use crate::domain::interrupt::{InterruptRecord, InterruptResolution, InterruptStatus};
use crate::domain::ring_buffer::ByteBoundedRing;
use crate::ports::error::AppError;
use crate::ports::repository::StateRepository;
use crate::ports::runtime::{PromptTurnResult, WorkerSession};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{OwnedRwLockReadGuard, watch};

struct LiveWorker {
    record: AgentRecord,
    attachment: Option<OwnedRwLockReadGuard<()>>,
    token: WorkerToken,
    session: Arc<dyn WorkerSession>,
    active_task_id: Option<TaskId>,
    transcript: ByteBoundedRing<TranscriptEntry>,
    latest_plan: Option<String>,
    latest_report: Option<StructuredReport>,
}

impl LiveWorker {
    fn new(
        record: AgentRecord,
        attachment: Option<OwnedRwLockReadGuard<()>>,
        token: WorkerToken,
        session: Arc<dyn WorkerSession>,
    ) -> Self {
        Self {
            record,
            attachment,
            token,
            session,
            active_task_id: None,
            transcript: ByteBoundedRing::new(MAX_TRANSCRIPT_ITEMS, MAX_TRANSCRIPT_BYTES),
            latest_plan: None,
            latest_report: None,
        }
    }

    fn begin_turn(
        &mut self,
        repo: &dyn StateRepository,
        prompt: &str,
        work_item_id: Option<crate::domain::ids::WorkItemId>,
    ) -> Result<TaskId, AppError> {
        if matches!(
            self.record.status(),
            AgentStatus::RunningTurn | AgentStatus::AwaitingInterrupt
        ) {
            return Err(DomainError::AgentBusy(self.record.info.id.clone()).into());
        }
        let task = history::working_task(&self.record.info.id, prompt, work_item_id);
        history::save_turn(
            repo,
            &mut self.record,
            AgentStatus::RunningTurn,
            &task,
            None,
        )?;
        self.active_task_id = Some(task.id.clone());
        self.latest_plan = None;
        self.latest_report = None;
        self.transcript.push(TranscriptEntry {
            kind: TranscriptKind::Prompt,
            text: task.prompt,
            timestamp_epoch_ms: task.created_at_epoch_ms,
        });
        Ok(task.id)
    }

    fn end_session(
        &mut self,
        repo: &dyn StateRepository,
        status: AgentStatus,
    ) -> Result<(), AppError> {
        if !self.record.status().is_terminal() {
            self.record.transition_to(status)?;
        }
        repo.upsert_agent(&self.record)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopMode {
    Kill,
    Cleanup,
}

/// Owns live worker state. Acquire lifecycle, then the live map, then the
/// repository when a change spans them. Session I/O runs after releasing guards.
pub(super) struct WorkerRegistry {
    repo: Arc<dyn StateRepository>,
    events: Arc<EventClock>,
    interrupts: InterruptReactor,
    lifecycle: Mutex<()>,
    workers: Mutex<HashMap<AgentId, LiveWorker>>,
    activity: Mutex<HashMap<AgentId, WorkerActivity>>,
}

impl WorkerRegistry {
    pub(super) fn new(repo: Arc<dyn StateRepository>) -> Arc<Self> {
        Arc::new(Self {
            repo,
            events: EventClock::new(),
            interrupts: InterruptReactor::new(),
            lifecycle: Mutex::default(),
            workers: Mutex::default(),
            activity: Mutex::default(),
        })
    }

    fn workers(&self) -> MutexGuard<'_, HashMap<AgentId, LiveWorker>> {
        self.workers.lock().unwrap_or_else(|e| e.into_inner())
    }
    // Display state has its own short critical sections. Status readers never
    // need the live session map or lifecycle lock.
    fn activity(&self) -> MutexGuard<'_, HashMap<AgentId, WorkerActivity>> {
        self.activity.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn preview(&self, id: &AgentId) -> ActivityPreview {
        self.activity()
            .get(id)
            .map(|a| a.preview().clone())
            .unwrap_or_default()
    }

    fn lifecycle(&self) -> MutexGuard<'_, ()> {
        self.lifecycle.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn agent(&self, id: &AgentId) -> Result<AgentRecord, AppError> {
        self.repo
            .get_agent(id)?
            .ok_or_else(|| DomainError::AgentNotFound(id.clone()).into())
    }

    pub(super) fn record_spawning(&self, info: &AgentInfo) -> Result<(), AppError> {
        self.save_spawn_state(&AgentRecord::from_state(
            info.clone(),
            AgentStatus::Spawning,
        ))
    }

    fn save_spawn_state(&self, record: &AgentRecord) -> Result<(), AppError> {
        let _lifecycle = self.lifecycle();
        if record.info.role == crate::domain::agent::RolePreset::Builder
            && self.repo.list_agents()?.iter().any(|other| {
                other.info.role == record.info.role
                    && other.info.cwd == record.info.cwd
                    && !other.status().is_terminal()
            })
        {
            return Err(DomainError::InvalidInput(format!(
                "a live builder already uses {}",
                record.info.cwd.display()
            ))
            .into());
        }
        self.repo.upsert_agent(record)?;
        self.events.transition(&record.info.id);
        Ok(())
    }

    pub(super) fn forget_spawn(&self, id: &AgentId) -> Result<(), AppError> {
        self.repo.forget_agent(id)?;
        self.events.transition(id);
        Ok(())
    }

    pub(super) async fn publish(
        &self,
        info: &mut AgentInfo,
        attachment: Option<OwnedRwLockReadGuard<()>>,
        token: WorkerToken,
        session: Arc<dyn WorkerSession>,
    ) -> Result<(), AppError> {
        info.acp_session_id = Some(session.acp_session_id().to_owned());
        let mut record = AgentRecord::from_state(info.clone(), AgentStatus::Spawning);
        record.transition_to(AgentStatus::Idle)?;
        let mut worker = LiveWorker::new(record, attachment, token, session);
        let id = worker.record.info.id.clone();
        let error = {
            let _lifecycle = self.lifecycle();
            let mut workers = self.workers();
            // The reader can receive a new selection between the handshake and publication.
            worker.record.info.selection = worker.session.model_selection();
            if worker.session.is_closed() {
                AppError::Runtime(format!(
                    "worker exited after handshake: {}",
                    worker.session.stderr_tail()
                ))
            } else if let Err(error) = self.repo.upsert_agent(&worker.record) {
                error
            } else {
                workers.insert(id.clone(), worker);
                self.events.transition(&id);
                return Ok(());
            }
        };
        worker.session.shutdown().await?;
        Err(error)
    }

    pub(super) fn update_selection(
        &self,
        id: &AgentId,
        selection: &ModelSelection,
    ) -> Result<(), AppError> {
        let _lifecycle = self.lifecycle();
        let mut workers = self.workers();
        if let Some(worker) = workers.get_mut(id)
            && !worker.record.status().is_terminal()
            && worker.record.info.selection != *selection
        {
            let mut next = worker.record.clone();
            next.info.selection = selection.clone();
            self.repo.upsert_agent(&next)?;
            worker.record = next;
            self.events.transition(id);
        }
        Ok(())
    }

    pub(super) fn begin_turn(
        &self,
        id: &AgentId,
        prompt: &str,
        work_item_id: Option<crate::domain::ids::WorkItemId>,
    ) -> Result<(TaskId, Arc<dyn WorkerSession>), AppError> {
        let _lifecycle = self.lifecycle();
        let mut workers = self.workers();
        let worker = workers
            .get_mut(id)
            .ok_or_else(|| DomainError::AgentNotFound(id.clone()))?;
        let task_id = worker.begin_turn(self.repo.as_ref(), prompt, work_item_id)?;
        self.activity().remove(id);
        self.events.transition(id);
        Ok((task_id, worker.session.clone()))
    }

    pub(super) fn complete_turn(
        &self,
        id: &AgentId,
        task_id: &TaskId,
        result: Result<PromptTurnResult, AppError>,
    ) -> Result<(), AppError> {
        let _lifecycle = self.lifecycle();
        let mut workers = self.workers();
        self.cancel_interrupts(id)?;
        let worker = workers.get_mut(id);
        let report = worker.as_ref().and_then(|w| w.latest_report.clone());
        let (mut task, next) = history::finish_task(self.repo.as_ref(), task_id, result, report)?;
        self.events.commit_settlement(id, |seq| {
            task.settled_seq = Some(seq);
            if let Some(worker) = worker {
                let status = if worker.record.status().is_terminal() {
                    worker.record.status()
                } else {
                    next
                };
                history::save_turn(self.repo.as_ref(), &mut worker.record, status, &task, None)?;
                worker.active_task_id = None;
                if let Some(activity) = self.activity().get_mut(id) {
                    activity.finish_turn();
                }
            } else {
                self.repo.upsert_task(&task)?;
            }
            Ok(())
        })
    }

    pub(super) fn dispatched_tasks(
        &self,
        ids: Vec<TaskId>,
        wait_seq: u64,
    ) -> Result<Vec<DispatchedTaskSummary>, AppError> {
        let _lifecycle = self.lifecycle();
        history::dispatched_tasks(self.repo.as_ref(), ids, wait_seq)
    }

    pub(super) fn session(&self, id: &AgentId) -> Result<Arc<dyn WorkerSession>, AppError> {
        self.workers()
            .get(id)
            .map(|w| w.session.clone())
            .ok_or_else(|| DomainError::AgentNotFound(id.clone()).into())
    }

    pub(super) async fn cancel_turn(&self, id: &AgentId) -> Result<(), AppError> {
        let session = {
            let _lifecycle = self.lifecycle();
            let session = self.session(id)?;
            self.cancel_interrupts(id)?;
            session
        };
        session.cancel_turn().await
    }

    pub(super) fn attached_sessions(&self, owner: &AgentId) -> Result<Vec<AgentId>, AppError> {
        let workers = self.workers();
        let mut attached = Vec::new();
        for (id, worker) in workers.iter() {
            let borrows_workspace = worker.record.info.worktree_of.as_ref() == Some(owner);
            if (borrows_workspace || id == owner) && worker.active_task_id.is_some() {
                return Err(DomainError::AgentBusy(id.clone()).into());
            }
            if borrows_workspace {
                attached.push(id.clone());
            }
        }
        Ok(attached)
    }

    pub(super) fn release_attachment(&self, id: &AgentId) {
        if let Some(worker) = self.workers().get_mut(id) {
            worker.attachment.take();
        }
    }

    pub(super) async fn kill(self: &Arc<Self>, id: &AgentId) -> Result<(), AppError> {
        // A disconnected MCP caller must not release a workspace while its process is stopping.
        let registry = Arc::clone(self);
        let id = id.clone();
        tokio::spawn(async move { registry.stop_session(&id, StopMode::Kill).await })
            .await
            .map_err(|error| AppError::Runtime(error.to_string()))?
    }

    pub(super) async fn close_idle(&self, id: &AgentId) -> Result<(), AppError> {
        self.stop_session(id, StopMode::Cleanup).await
    }

    async fn stop_session(&self, id: &AgentId, mode: StopMode) -> Result<(), AppError> {
        let mut worker = {
            let _lifecycle = self.lifecycle();
            let mut workers = self.workers();
            match workers.get(id) {
                None if mode == StopMode::Cleanup => {
                    self.events.transition(id);
                    return Ok(());
                }
                Some(w) if mode == StopMode::Cleanup && w.active_task_id.is_some() => {
                    return Err(DomainError::AgentBusy(id.clone()).into());
                }
                _ => {}
            }
            self.cancel_interrupts(id)?;
            workers
                .remove(id)
                .ok_or_else(|| DomainError::AgentNotFound(id.clone()))?
        };
        let result = worker.session.shutdown().await;
        let _lifecycle = self.lifecycle();
        if let Err(error) = result {
            self.restore_failed_shutdown(worker);
            self.events.settled(id);
            return Err(error);
        }
        self.activity().remove(id);
        worker.end_session(self.repo.as_ref(), AgentStatus::Terminated)?;
        self.events.settled(id);
        Ok(())
    }

    fn restore_failed_shutdown(&self, mut worker: LiveWorker) {
        let mut workers = self.workers();
        let id = worker.record.info.id.clone();
        if let Err(error) = worker.end_session(self.repo.as_ref(), AgentStatus::Failed) {
            tracing::error!(%id, %error, "could not record failed shutdown");
        }
        // A turn may have settled while the detached process was stopping.
        if let Some(task_id) = &worker.active_task_id {
            match self.repo.get_task(task_id) {
                Ok(Some(task)) if task.status.is_terminal() => worker.active_task_id = None,
                Err(error) => {
                    tracing::error!(%id, %task_id, %error, "could not read task after failed shutdown")
                }
                _ => {}
            }
        }
        workers.insert(id, worker);
    }

    pub(super) async fn shutdown_all(&self) {
        let workers = {
            let _lifecycle = self.lifecycle();
            let mut workers = self.workers();
            self.activity().clear();
            std::mem::take(&mut *workers)
        };
        for (id, mut worker) in workers {
            {
                let _lifecycle = self.lifecycle();
                if let Err(error) = self.cancel_interrupts(&id) {
                    tracing::error!(%id, %error, "could not cancel pending interrupts during shutdown");
                }
                if let Err(error) = worker.end_session(self.repo.as_ref(), AgentStatus::Terminated)
                {
                    tracing::error!(%id, %error, "could not record worker shutdown");
                }
                self.events.settled(&id);
            }
            if let Err(error) = worker.session.shutdown().await {
                tracing::error!(%id, %error, "worker shutdown failed");
            }
        }
    }

    pub(super) fn note_exit(&self, id: &AgentId, reason: Option<String>) {
        if let Some(session) = self.record_exit(id, reason) {
            let id = id.clone();
            tokio::spawn(async move {
                if let Err(error) = session.shutdown().await {
                    tracing::error!(%id, %error, "failed to reap exited worker");
                }
            });
        }
    }

    fn record_exit(&self, id: &AgentId, reason: Option<String>) -> Option<Arc<dyn WorkerSession>> {
        let _lifecycle = self.lifecycle();
        let mut workers = self.workers();
        if let Err(error) = self.cancel_interrupts(id) {
            tracing::error!(%id, %error, "could not cancel interrupts after worker exit");
        }
        let session = workers
            .get_mut(id)
            .filter(|w| !w.record.status().is_terminal())
            .map(|worker| {
                if let Some(text) = reason {
                    worker.transcript.push(TranscriptEntry {
                        kind: TranscriptKind::SystemNotice,
                        text,
                        timestamp_epoch_ms: now_epoch_ms(),
                    });
                }
                if let Err(error) = worker.end_session(self.repo.as_ref(), AgentStatus::Failed) {
                    tracing::error!(%id, %error, "could not record unexpected worker exit");
                }
                worker.session.clone()
            });
        if session.is_some() {
            self.events.settled(id);
        }
        session
    }

    fn update_activity(
        &self,
        id: &AgentId,
        update: impl FnOnce(&mut LiveWorker, &mut WorkerActivity),
    ) {
        if let Some(worker) = self.workers().get_mut(id) {
            update(worker, self.activity().entry(id.clone()).or_default());
            self.events.activity(id);
        }
    }
    pub(super) fn note_transcript(&self, id: &AgentId, entry: TranscriptEntry) {
        self.update_activity(id, |worker, activity| {
            activity.update(&entry);
            worker.transcript.push(entry);
        });
    }
    pub(super) fn note_tool(
        &self,
        id: &AgentId,
        tool_id: &str,
        title: Option<&str>,
        finished: bool,
    ) {
        self.update_activity(id, |_, activity| {
            activity.update_tool(tool_id, title, finished)
        });
    }
    pub(super) fn note_plan(&self, id: &AgentId, plan: String) {
        self.update_activity(id, |worker, activity| {
            activity.update_plan(&plan);
            worker.latest_plan = Some(plan);
        });
    }

    pub(super) fn authenticate_worker(&self, token: &str) -> Result<AgentId, DomainError> {
        self.workers()
            .iter()
            .find(|(_, w)| w.token.verify(token))
            .map(|(id, _)| id.clone())
            .ok_or(DomainError::UnauthorizedWorker)
    }

    pub(super) fn store_report(
        &self,
        token: &str,
        report: StructuredReport,
    ) -> Result<(), AppError> {
        let mut workers = self.workers();
        let worker = workers
            .values_mut()
            .find(|w| w.token.verify(token))
            .ok_or(DomainError::UnauthorizedWorker)?;
        worker.latest_report = Some(report);
        Ok(())
    }
    fn pending_interrupt(&self, id: &InterruptId) -> Result<InterruptRecord, AppError> {
        let record = self
            .repo
            .get_interrupt(id)?
            .ok_or_else(|| DomainError::InterruptNotFound(id.clone()))?;
        if record.status != InterruptStatus::Pending {
            return Err(DomainError::InterruptAlreadySettled(id.clone()).into());
        }
        Ok(record)
    }

    pub(super) fn resolve_interrupt(
        &self,
        id: &InterruptId,
        resolution: InterruptResolution,
    ) -> Result<InterruptRecord, AppError> {
        let _lifecycle = self.lifecycle();
        let mut record = self.pending_interrupt(id)?;
        record.kind.validate_resolution(&resolution)?;
        record.status = InterruptStatus::Resolved;
        record.resolution = Some(resolution.clone());
        self.save_interrupt(&record)?;
        self.interrupts.resolve(id, resolution)?;
        self.events.transition(&record.agent_id);
        Ok(record)
    }

    pub(super) async fn wait_for_interrupt(
        &self,
        record: &InterruptRecord,
    ) -> Result<Option<InterruptResolution>, AppError> {
        let mut pending = {
            let _lifecycle = self.lifecycle();
            let ticket = self
                .interrupts
                .register_waiter(record.id.clone(), record.agent_id.clone());
            self.save_interrupt(record)?;
            self.events.interrupt(&record.agent_id);
            RegisteredInterrupt {
                registry: self,
                id: &record.id,
                ticket,
            }
        };
        Ok(pending.ticket.receive().await)
    }

    fn abandon_interrupt(&self, id: &InterruptId) {
        let _lifecycle = self.lifecycle();
        if let Ok(mut record) = self.pending_interrupt(id) {
            record.status = InterruptStatus::Cancelled;
            if let Err(error) = self.save_interrupt(&record) {
                tracing::warn!(%error, "interrupted waiter lost its active turn");
                if let Err(error) = self.repo.upsert_interrupt(&record) {
                    tracing::error!(%id, %error, "could not cancel abandoned interrupt");
                }
            }
            self.events.transition(&record.agent_id);
        }
    }

    // Called inside the lifecycle critical section. No repository guard survives a call.
    fn save_interrupt(&self, record: &InterruptRecord) -> Result<(), AppError> {
        let mut workers = self.workers();
        let worker = workers
            .get_mut(&record.agent_id)
            .ok_or_else(|| DomainError::AgentNotFound(record.agent_id.clone()))?;
        let task = worker
            .active_task_id
            .as_ref()
            .ok_or_else(|| DomainError::InvalidInput("worker has no active turn".into()))?;
        history::save_interrupt(self.repo.as_ref(), &mut worker.record, task, record)
    }

    fn cancel_interrupts(&self, id: &AgentId) -> Result<(), AppError> {
        for id in self.interrupts.cancel_all_for_agent(id) {
            if let Some(mut pending) = self.repo.get_interrupt(&id)? {
                pending.status = InterruptStatus::Cancelled;
                self.repo.upsert_interrupt(&pending)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn pending_count(&self) -> usize {
        self.interrupts.pending_count()
    }

    pub(super) fn subscribe(&self, activity: bool) -> watch::Receiver<u64> {
        self.events.subscribe(activity)
    }

    pub(super) fn cursor_for(
        &self,
        snapshot: &AwaitEventsSnapshot,
        baseline: u64,
        wake: super::commands::WakeCondition,
    ) -> EventCursor {
        self.events.cursor_for(
            snapshot
                .agents
                .iter()
                .map(|card| (&card.agent.info.id, card.pending_interrupt.is_some())),
            snapshot.seq,
            baseline,
            wake,
        )
    }

    pub(super) fn snapshot(
        &self,
        ids: Option<&[AgentId]>,
        group: Option<&GroupId>,
        since_seq: Option<u64>,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        let _lifecycle = self.lifecycle();
        let seq = *self.events.subscribe(true).borrow();
        history::snapshot(self.repo.as_ref(), seq, since_seq, ids, group, |id| {
            self.preview(id)
        })
    }

    pub(super) fn compact_snapshot(
        &self,
        scope: &crate::ports::repository::WaitScope<'_>,
        baseline: Option<u64>,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        let _lifecycle = self.lifecycle();
        let head = *self.events.subscribe(true).borrow();
        let baseline = baseline.unwrap_or(head);
        let expired = baseline < self.events.started() || baseline > head;
        let after = if expired { head } else { baseline };
        let page = self
            .repo
            .wait_page(scope, after, head, &self.events.changed_agents(after))?;
        let mut snapshot = history::cards(page.seq, page.agents, page.tasks, page.pending, |id| {
            self.preview(id)
        });
        snapshot.has_more = page.has_more;
        snapshot.resync_required = expired || page.history_pruned;
        Ok(snapshot)
    }

    pub(super) fn status_snapshot(&self, all: bool) -> Result<StatusSnapshot, AppError> {
        // Read the cursor first so a subsequent await cannot skip a transition
        // committed while this independent WAL snapshot was being assembled.
        let seq = *self.events.subscribe(true).borrow();
        let rows = self.repo.status_records(all)?;
        Ok(StatusSnapshot {
            snapshot: history::cards(
                seq,
                rows.agents,
                rows.tasks,
                rows.pending_interrupts,
                |id| self.preview(id),
            ),
            agent_count: rows.agent_count,
            task_count: rows.task_count,
        })
    }

    pub(super) fn inspect(
        &self,
        id: &AgentId,
        limit: usize,
        task: Option<&TaskId>,
        task_limit: Option<u32>,
    ) -> Result<AgentInspection, AppError> {
        let _lifecycle = self.lifecycle();
        let workers = self.workers();
        let live = workers.get(id);
        let agent = match live {
            Some(worker) => worker.record.clone(),
            None => self.agent(id)?,
        };
        Ok(AgentInspection {
            agent,
            activity: self.preview(id),
            plan: live.and_then(|w| w.latest_plan.clone()),
            latest_report: live.and_then(|w| w.latest_report.clone()),
            stderr_tail: live.map(|w| w.session.stderr_tail()).unwrap_or_default(),
            transcript_tail: live
                .map(|w| w.transcript.tail(limit).into_iter().cloned().collect())
                .unwrap_or_default(),
            pending_interrupt: self
                .repo
                .list_pending_interrupts()?
                .into_iter()
                .find(|i| i.agent_id == *id),
            tasks: self.repo.agent_tasks(id, task, task_limit)?,
            files_changed: None,
        })
    }
}

struct RegisteredInterrupt<'a> {
    registry: &'a WorkerRegistry,
    id: &'a InterruptId,
    ticket: PendingInterruptTicket,
}
impl Drop for RegisteredInterrupt<'_> {
    fn drop(&mut self) {
        self.registry.abandon_interrupt(self.id);
    }
}

pub(super) fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
