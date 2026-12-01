use super::callbacks::WorkerCallbacks;
pub use super::commands::*;
use super::{
    permissions::PermissionService, reactor::InterruptReactor, status::StatusService,
    turns::TurnService, workers::WorkerRegistry, workspaces::WorkspaceService,
};
use crate::ports::{
    profiles::ProfileCatalog, repository::StateRepository, runtime::AgentRuntime,
    workspace::WorkspaceManager,
};
use std::sync::Arc;

/// Composes the use cases for one daemon. Each service owns its operations and dependencies.
pub struct OrchestratorService {
    pub turns: Arc<TurnService>,
    pub permissions: Arc<PermissionService>,
    pub status: Arc<StatusService>,
    pub workspaces: Arc<WorkspaceService>,
}

impl OrchestratorService {
    #[must_use]
    pub fn new(
        config: OrchestratorConfig,
        runtime: Arc<dyn AgentRuntime>,
        workspaces: Arc<dyn WorkspaceManager>,
        repo: Arc<dyn StateRepository>,
        profiles: Arc<dyn ProfileCatalog>,
    ) -> Arc<Self> {
        let registry = WorkerRegistry::new(repo.clone());
        let permissions = Arc::new(PermissionService {
            registry: registry.clone(),
            reactor: Arc::new(InterruptReactor::new()),
        });
        let status = Arc::new(StatusService {
            registry: registry.clone(),
            workspaces: workspaces.clone(),
        });
        let turns = Arc::new(TurnService {
            registry: registry.clone(),
            permissions: permissions.clone(),
            status: status.clone(),
        });
        let callbacks = Arc::new(WorkerCallbacks {
            registry: Arc::downgrade(&registry),
            permissions: Arc::downgrade(&permissions),
            turns: Arc::downgrade(&turns),
            repo,
        });
        let workspaces = Arc::new(WorkspaceService {
            access: Default::default(),
            registry,
            config,
            runtime,
            workspaces,
            profiles,
            callbacks,
            turns: turns.clone(),
        });
        Arc::new(Self {
            turns,
            permissions,
            status,
            workspaces,
        })
    }
}
