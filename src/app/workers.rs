mod history;
#[cfg(test)]
mod tests;

use super::activity::{MAX_TRANSCRIPT_BYTES, MAX_TRANSCRIPT_ITEMS, WorkerActivity};
use super::commands::DispatchedTaskSummary;
use super::events::{EventClock, EventCursor};
use super::reactor::{InterruptReactor, PendingInterruptTicket};
use super::views::{AgentInspection, AwaitEventsSnapshot};
use crate::domain::agent::{
    AgentInfo, AgentRecord, AgentStatus, RolePreset, StructuredReport, TranscriptEntry,
    TranscriptKind,
};
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, GroupId, InterruptId, TaskId, WorkerToken};
use crate::domain::interrupt::{
    InterruptKind, InterruptRecord, InterruptResolution, InterruptStatus,
};
use crate::domain::policy::PermissionScope;
use crate::domain::ring_buffer::ByteBoundedRing;
use crate::ports::error::AppError;
use crate::ports::repository::StateRepository;
use crate::ports::runtime::{PromptTurnResult, WorkerSession};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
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
    approvals: HashSet<PermissionScope>,
    activity: WorkerActivity,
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
            approvals: HashSet::new(),
            activity: WorkerActivity::default(),
        }
    }

    fn begin_turn(&mut self, repo: &dyn StateRepository, prompt: &str) -> Result<TaskId, AppError> {
        if matches!(
            self.record.status(),
            AgentStatus::RunningTurn | AgentStatus::AwaitingInterrupt
        ) {
            return Err(DomainError::AgentBusy(self.record.info.id.clone()).into());
        }
        let task = history::working_task(&self.record.info.id, prompt);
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
        self.activity = WorkerActivity::default();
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
}

impl WorkerRegistry {
    pub(super) fn new(repo: Arc<dyn StateRepository>) -> Arc<Self> {
        Arc::new(Self {
            repo,
            events: EventClock::new(),
            interrupts: InterruptReactor::new(),
            lifecycle: Mutex::default(),
            workers: Mutex::default(),
        })
    }

    fn workers(&self) -> MutexGuard<'_, HashMap<AgentId, LiveWorker>> {
        self.workers.lock().unwrap_or_else(|e| e.into_inner())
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
        self.repo.upsert_agent(record)?;
        self.events.transition(&record.info.id);
        Ok(())
    }

    pub(super) fn fail_spawn(&self, info: AgentInfo) -> Result<(), AppError> {
        let mut record = AgentRecord::from_state(info, AgentStatus::Spawning);
        record.transition_to(AgentStatus::Failed)?;
        self.save_spawn_state(&record)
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
        let worker = LiveWorker::new(record, attachment, token, session);
        let id = worker.record.info.id.clone();
        let error = {
            let _lifecycle = self.lifecycle();
            let mut workers = self.workers();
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

    pub(super) fn begin_turn(
        &self,
        id: &AgentId,
        prompt: &str,
    ) -> Result<(TaskId, Arc<dyn WorkerSession>), AppError> {
        let _lifecycle = self.lifecycle();
        let mut workers = self.workers();
        let worker = workers
            .get_mut(id)
            .ok_or_else(|| DomainError::AgentNotFound(id.clone()))?;
        let task_id = worker.begin_turn(self.repo.as_ref(), prompt)?;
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
        let (task, next) = history::finish_task(self.repo.as_ref(), task_id, result, report)?;
        if let Some(worker) = worker {
            let status = if worker.record.status().is_terminal() {
                worker.record.status()
            } else {
                next
            };
            history::save_turn(self.repo.as_ref(), &mut worker.record, status, &task, None)?;
            worker.active_task_id = None;
            worker.activity.finish_turn();
        } else {
            self.repo.upsert_task(&task)?;
        }
        self.events.transition(id);
        Ok(())
    }

    pub(super) fn dispatched_tasks(
        &self,
        ids: Vec<TaskId>,
    ) -> Result<Vec<DispatchedTaskSummary>, AppError> {
        let _lifecycle = self.lifecycle();
        history::dispatched_tasks(self.repo.as_ref(), ids)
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
            self.events.transition(id);
            return Err(error);
        }
        worker.end_session(self.repo.as_ref(), AgentStatus::Terminated)?;
        self.events.transition(id);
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
            std::mem::take(&mut *self.workers())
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
                self.events.transition(&id);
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
        self.events.transition(id);
        session
    }

    fn update_activity(&self, id: &AgentId, update: impl FnOnce(&mut LiveWorker)) {
        if let Some(worker) = self.workers().get_mut(id) {
            update(worker);
            self.events.activity(id);
        }
    }
    pub(super) fn note_transcript(&self, id: &AgentId, entry: TranscriptEntry) {
        self.update_activity(id, |worker| {
            worker.activity.update(&entry);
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
        self.update_activity(id, |worker| {
            worker.activity.update_tool(tool_id, title, finished)
        });
    }
    pub(super) fn note_plan(&self, id: &AgentId, plan: String) {
        self.update_activity(id, |worker| {
            worker.activity.update_plan(&plan);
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
    pub(super) fn permission_context(&self, id: &AgentId) -> Option<(RolePreset, PathBuf)> {
        self.workers()
            .get(id)
            .map(|w| (w.record.info.role, w.record.info.cwd.clone()))
    }
    pub(super) fn has_approval(&self, id: &AgentId, scope: &PermissionScope) -> bool {
        self.workers()
            .get(id)
            .is_some_and(|w| w.approvals.contains(scope))
    }
    pub(super) fn remember_approval(&self, id: &AgentId, scope: PermissionScope) {
        if let Some(worker) = self.workers().get_mut(id) {
            worker.approvals.insert(scope);
        }
    }

    pub(super) fn pending_interrupt(&self, id: &InterruptId) -> Result<InterruptRecord, AppError> {
        let record = self
            .repo
            .get_interrupt(id)?
            .ok_or_else(|| DomainError::InterruptNotFound(id.clone()))?;
        if record.status != InterruptStatus::Pending {
            return Err(DomainError::InterruptAlreadySettled(id.clone()).into());
        }
        Ok(record)
    }

    pub(super) fn require_human(&self, id: &InterruptId) -> Result<InterruptRecord, AppError> {
        let _lifecycle = self.lifecycle();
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
        self.repo.upsert_interrupt(&record)?;
        self.events.transition(&record.agent_id);
        Ok(record)
    }

    pub(super) fn resolve_interrupt(
        &self,
        id: &InterruptId,
        resolution: InterruptResolution,
        human: bool,
    ) -> Result<InterruptRecord, AppError> {
        let _lifecycle = self.lifecycle();
        let mut record = self.pending_interrupt(id)?;
        record.kind.validate_resolution(&resolution, human)?;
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
            self.events.transition(&record.agent_id);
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
        activity: bool,
    ) -> EventCursor {
        self.events.cursor_for(
            snapshot.agents.iter().map(|card| &card.agent.info.id),
            snapshot.seq,
            baseline,
            activity,
        )
    }

    pub(super) fn snapshot(
        &self,
        ids: Option<&[AgentId]>,
        group: Option<&GroupId>,
    ) -> Result<AwaitEventsSnapshot, AppError> {
        let _lifecycle = self.lifecycle();
        let workers = self.workers();
        let seq = *self.events.subscribe(true).borrow();
        history::snapshot(self.repo.as_ref(), seq, ids, group, |id| {
            workers
                .get(id)
                .map(|w| w.activity.preview().clone())
                .unwrap_or_default()
        })
    }

    pub(super) fn inspect(&self, id: &AgentId, limit: usize) -> Result<AgentInspection, AppError> {
        let _lifecycle = self.lifecycle();
        let workers = self.workers();
        let live = workers.get(id);
        let agent = match live {
            Some(worker) => worker.record.clone(),
            None => self.agent(id)?,
        };
        Ok(AgentInspection {
            agent,
            activity: live
                .map(|w| w.activity.preview().clone())
                .unwrap_or_default(),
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
            tasks: self.repo.agent_tasks(id)?,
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
