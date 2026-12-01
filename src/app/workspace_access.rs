use crate::{domain::ids::AgentId, ports::error::AppError};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

/// Readers hold their builder's directory through handshake and process shutdown.
/// Merge takes exclusive access before touching Git or stopping the builder.
#[derive(Default)]
pub(super) struct WorkspaceAccess(Mutex<HashMap<AgentId, Weak<RwLock<()>>>>);

impl WorkspaceAccess {
    fn workspace(&self, builder: &AgentId) -> Arc<RwLock<()>> {
        let mut locks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lock) = locks.get(builder).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, entry| entry.strong_count() > 0);
        let lock = Arc::new(RwLock::new(()));
        locks.insert(builder.clone(), Arc::downgrade(&lock));
        lock
    }
    pub(super) fn attach(&self, builder: &AgentId) -> Result<OwnedRwLockReadGuard<()>, AppError> {
        self.workspace(builder)
            .try_read_owned()
            .map_err(|_| AppError::Workspace(format!("builder {builder} is merging its workspace")))
    }
    pub(super) fn merge(&self, builder: &AgentId) -> Result<OwnedRwLockWriteGuard<()>, AppError> {
        self.workspace(builder).try_write_owned().map_err(|_| {
            AppError::Workspace(format!(
                "workspace {builder} is in use; close attached sessions before merging"
            ))
        })
    }
}
