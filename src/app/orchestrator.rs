use super::callbacks::WorkerCallbacks;
pub use super::commands::*;
use super::{
    permissions::PermissionService, status::StatusService, turns::TurnService,
    workers::WorkerRegistry, workspaces::WorkspaceService,
};
use crate::ports::{
    profiles::ProfileCatalog, repository::StateRepository, runtime::AgentRuntime,
    workspace::WorkspaceManager,
};
use std::sync::Arc;

/// Composes the use cases for one daemon. Each service owns its operations and dependencies.
pub struct OrchestratorService {
    pub feed: Arc<dyn crate::ports::activity_feed::ActivityFeed>,
    pub board: Arc<dyn crate::ports::work_items::WorkItemRepository>,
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
        let feed: Arc<dyn crate::ports::activity_feed::ActivityFeed> = repo.clone();
        let board: Arc<dyn crate::ports::work_items::WorkItemRepository> = repo.clone();
        let registry = WorkerRegistry::new(repo.clone());
        let permissions = Arc::new(PermissionService {
            registry: registry.clone(),
        });
        let status = Arc::new(StatusService {
            registry: registry.clone(),
            workspaces: workspaces.clone(),
        });
        let turns = Arc::new(TurnService {
            registry: registry.clone(),
            status: status.clone(),
        });
        let callbacks = Arc::new(WorkerCallbacks::new(&registry, &permissions, repo));
        let workspaces = Arc::new(WorkspaceService {
            access: Default::default(),
            gate: Default::default(),
            closing: Default::default(),
            registry,
            config,
            runtime,
            workspaces,
            profiles,
            callbacks,
            board: board.clone(),
        });
        Arc::new(Self {
            feed,
            board,
            turns,
            permissions,
            status,
            workspaces,
        })
    }
}
