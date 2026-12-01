use crate::app::activity::{MAX_TRANSCRIPT_BYTES, MAX_TRANSCRIPT_ITEMS, WorkerActivity};
use crate::app::events::EventClock;

use crate::domain::agent::{AgentRecord, StructuredReport, TranscriptEntry};
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, TaskId, WorkerToken};
use crate::domain::policy::PermissionScope;
use crate::domain::ring_buffer::ByteBoundedRing;
use crate::ports::repository::StateRepository;
use crate::ports::runtime::WorkerSession;
use crate::ports::workspace::ProvisionedWorkspace;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) struct LiveWorker {
    pub(super) record: AgentRecord,
    pub(super) workspace: ProvisionedWorkspace,
    pub(super) attachment: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    pub(super) worker_token: WorkerToken,
    pub(super) session: Arc<dyn WorkerSession>,
    pub(super) active_task_id: Option<TaskId>,
    pub(super) transcript: ByteBoundedRing<TranscriptEntry>,
    pub(super) latest_plan: Option<String>,
    pub(super) latest_report: Option<StructuredReport>,
    pub(super) approvals: HashSet<PermissionScope>,

    pub(super) activity: WorkerActivity,
}

impl LiveWorker {
    pub(super) fn new(
        record: AgentRecord,
        workspace: ProvisionedWorkspace,
        attachment: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
        worker_token: WorkerToken,
        session: Arc<dyn WorkerSession>,
    ) -> Self {
        Self {
            record,
            workspace,
            attachment,
            worker_token,
            session,
            active_task_id: None,
            transcript: ByteBoundedRing::new(MAX_TRANSCRIPT_ITEMS, MAX_TRANSCRIPT_BYTES),
            latest_plan: None,
            latest_report: None,
            approvals: HashSet::new(),
            activity: WorkerActivity::default(),
        }
    }
}

pub(super) struct WorkerRegistry {
    pub(super) repo: Arc<dyn StateRepository>,
    pub(super) events: Arc<EventClock>,
    lifecycle: Mutex<()>,
    workers: Mutex<HashMap<AgentId, LiveWorker>>,
}

impl WorkerRegistry {
    pub(super) fn new(repo: Arc<dyn StateRepository>) -> Arc<Self> {
        Arc::new(Self {
            repo,
            events: EventClock::new(),
            lifecycle: Mutex::default(),
            workers: Mutex::default(),
        })
    }

    /// Check for EOF and publish while holding the same lock used by runtime callbacks.
    pub(super) async fn publish(
        &self,
        worker: LiveWorker,
    ) -> Result<(), crate::ports::error::AppError> {
        let error = {
            let mut workers = self.workers();
            if worker.session.is_closed() {
                crate::ports::error::AppError::Runtime(format!(
                    "worker exited after handshake: {}",
                    worker.session.stderr_tail()
                ))
            } else if let Err(error) = self.repo.upsert_agent(&worker.record) {
                error
            } else {
                workers.insert(worker.record.info.id.clone(), worker);
                return Ok(());
            }
        };
        // Keep the worker's borrowed workspace alive until the process is reaped.
        worker.session.shutdown().await?;
        Err(error)
    }

    pub(super) fn workers(&self) -> MutexGuard<'_, HashMap<AgentId, LiveWorker>> {
        lock_unpoisoned(&self.workers)
    }
    pub(super) fn lifecycle(&self) -> MutexGuard<'_, ()> {
        lock_unpoisoned(&self.lifecycle)
    }
    pub fn authenticate_worker(&self, bearer_token: &str) -> Result<AgentId, DomainError> {
        let guard = self.workers();
        for (agent_id, worker) in guard.iter() {
            if worker.worker_token.verify(bearer_token) {
                return Ok(agent_id.clone());
            }
        }
        Err(DomainError::UnauthorizedWorker)
    }
}
fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

pub(super) fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
