use super::commands::*;
use super::workers::{LiveWorker, WorkerRegistry, now_epoch_ms};
use crate::domain::agent::{AgentRecord, AgentStatus, RolePreset, WorkspaceMode};
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, WorkerToken};
use crate::ports::error::AppError;
use crate::ports::profiles::{ProfileCatalog, ProfileHealth};
use crate::ports::runtime::{
    AgentRuntime, LoopbackMcpEndpoint, RuntimeEventSink, SpawnSessionSpec,
};
use crate::ports::workspace::{
    MergeStrategy, ProvisionedWorkspace, WorkspaceManager, WorkspaceMergeOutcome,
};
use std::collections::BTreeMap;
use std::sync::Arc;

use super::turns::TurnService;

pub struct WorkspaceService {
    pub(super) access: super::workspace_access::WorkspaceAccess,
    pub(super) config: OrchestratorConfig,
    pub(super) runtime: Arc<dyn AgentRuntime>,
    pub(super) profiles: Arc<dyn ProfileCatalog>,
    pub(super) registry: Arc<WorkerRegistry>,
    pub(super) turns: Arc<TurnService>,
    pub(super) callbacks: Arc<dyn RuntimeEventSink>,
    pub(super) workspaces: Arc<dyn WorkspaceManager>,
}
impl WorkspaceService {
    pub async fn spawn_agents(
        self: &Arc<Self>,
        requests: Vec<SpawnAgentRequest>,
    ) -> Result<Vec<SpawnResult>, AppError> {
        if requests.is_empty() {
            return Err(DomainError::InvalidInput(
                "spawn_agents requires at least one entry".into(),
            )
            .into());
        }
        let mut summaries = Vec::with_capacity(requests.len());
        for req in requests {
            let name = req.name.clone();
            let profile = req.profile.clone();
            // The daemon owns provisioning through cleanup even if the MCP caller disconnects.
            let service = Arc::clone(self);
            let result = tokio::spawn(async move { service.spawn_single_agent(req).await })
                .await
                .map_err(|e| AppError::Runtime(e.to_string()))
                .and_then(|result| result);
            summaries.push(match result {
                Ok(agent) => SpawnResult::Spawned(agent),
                Err(err) => SpawnResult::Failed {
                    name,
                    profile,
                    error: err.to_string(),
                },
            });
        }
        Ok(summaries)
    }

    async fn prepare_workspace(
        &self,
        agent: &AgentId,
        req: &SpawnAgentRequest,
    ) -> Result<
        (
            ProvisionedWorkspace,
            Option<tokio::sync::OwnedRwLockReadGuard<()>>,
        ),
        AppError,
    > {
        if let Some(builder_id) = &req.worktree_of {
            if req.repo_root.is_some() || req.workspace_mode.is_some() {
                return Err(DomainError::InvalidInput(
                    "worktree_of already selects the workspace; omit repo_root and workspace_mode"
                        .into(),
                )
                .into());
            }
            let attachment = self.access.attach(builder_id)?;
            let builder = self
                .registry
                .repo
                .get_agent(builder_id)?
                .ok_or_else(|| DomainError::AgentNotFound(builder_id.clone()))?;
            if builder.status() == AgentStatus::Spawning {
                return Err(DomainError::AgentBusy(builder_id.clone()).into());
            }
            if builder.info.role != RolePreset::Builder || builder.info.worktree_of.is_some() {
                return Err(DomainError::InvalidInput(
                    "worktree_of must identify a builder that owns its workspace".into(),
                )
                .into());
            }
            let mut workspace = self
                .workspaces
                .provision(&builder.info.cwd, agent, WorkspaceMode::Shared)
                .await?;
            workspace.repo_root = builder.info.repo_root;
            workspace.worktree_branch = builder.info.worktree_branch;
            return Ok((workspace, Some(attachment)));
        }
        if req.role == RolePreset::Reviewer {
            return Err(DomainError::InvalidInput(
                "a reviewer needs worktree_of with its builder's agent ID".into(),
            )
            .into());
        }
        let root = req.repo_root.as_deref().ok_or_else(|| {
            DomainError::InvalidInput("repo_root is required for a new workspace".into())
        })?;
        let mode = req
            .workspace_mode
            .unwrap_or(if req.role == RolePreset::Builder {
                WorkspaceMode::GitWorktree
            } else {
                WorkspaceMode::Shared
            });
        Ok((self.workspaces.provision(root, agent, mode).await?, None))
    }

    async fn spawn_single_agent(
        self: &Arc<Self>,
        req: SpawnAgentRequest,
    ) -> Result<SpawnedAgentSummary, AppError> {
        let profile = self
            .profiles
            .resolve(&req.profile)
            .ok_or_else(|| DomainError::ProfileNotFound(req.profile.clone()))?;

        let agent_id = AgentId::generate();
        let (provisioned, attachment) = self.prepare_workspace(&agent_id, &req).await?;

        let worker_token = WorkerToken::generate();
        let mut config_overrides = BTreeMap::new();
        if let Some(model) = req.model {
            config_overrides.insert("model".into(), model);
        }

        let spec = SpawnSessionSpec {
            agent_id: agent_id.clone(),
            profile: profile.clone(),
            cwd: provisioned.cwd.clone(),
            system_prompt: req.system_prompt,
            config_overrides,
            loopback_mcp: LoopbackMcpEndpoint {
                http_url: format!("{}/mcp/worker", self.config.daemon_base_url),
                acpee_executable: self.config.acpee_executable.clone(),
                daemon_base_url: self.config.daemon_base_url.clone(),
                worker_token: worker_token.clone(),
            },
        };

        let mut record = AgentRecord::from_state(
            crate::domain::agent::AgentInfo {
                id: agent_id.clone(),
                name: req.name.clone(),
                profile_id: profile.id.clone(),
                role: req.role,
                group_id: req.group_id,
                workspace_mode: provisioned.mode,
                worktree_of: req.worktree_of,
                repo_root: provisioned.repo_root.clone(),
                cwd: provisioned.cwd.clone(),
                worktree_branch: provisioned.worktree_branch.clone(),
                acp_session_id: None,
                created_at_epoch_ms: now_epoch_ms(),
            },
            AgentStatus::Spawning,
        );
        let sink: Arc<dyn RuntimeEventSink> = self.callbacks.clone();
        let launch = async {
            self.registry.repo.upsert_agent(&record)?;
            self.registry.events.transition(&agent_id);
            let session = self.runtime.spawn_session(spec, sink).await?;
            record.info.acp_session_id = Some(session.acp_session_id().to_owned());
            record.transition_to(AgentStatus::Idle)?;
            self.registry
                .publish(LiveWorker::new(
                    record.clone(),
                    provisioned.clone(),
                    attachment,
                    worker_token,
                    session.clone(),
                ))
                .await?;
            Ok(session.acp_session_id().to_owned())
        };
        let acp_session_id = match launch.await {
            Ok(id) => id,
            Err(error) => {
                let cleanup = self.workspaces.cleanup(&provisioned).await;
                record.transition_to(AgentStatus::Failed)?;
                self.registry.repo.upsert_agent(&record)?;
                self.registry.events.transition(&agent_id);
                cleanup
                    .map_err(|e| AppError::Workspace(format!("{error}; rollback failed: {e}")))?;
                return Err(error);
            }
        };
        let summary = SpawnedAgentSummary {
            agent_id: agent_id.clone(),
            name: record.info.name.clone(),
            profile: record.info.profile_id.clone(),
            role: record.info.role,
            workspace_mode: record.info.workspace_mode,
            cwd: record.info.cwd.clone(),
            worktree_branch: record.info.worktree_branch.clone(),
            acp_session_id,
        };

        self.registry.events.transition(&agent_id);

        Ok(summary)
    }

    pub async fn merge_worktree(
        self: &Arc<Self>,
        agent_id: &AgentId,
        strategy: MergeStrategy,
        cleanup: bool,
    ) -> Result<WorkspaceMergeOutcome, AppError> {
        let service = self.clone();
        let id = agent_id.clone();
        tokio::spawn(async move { service.merge(&id, strategy, cleanup).await })
            .await
            .map_err(|error| AppError::Runtime(error.to_string()))?
    }

    async fn merge(
        &self,
        agent_id: &AgentId,
        strategy: MergeStrategy,
        cleanup: bool,
    ) -> Result<WorkspaceMergeOutcome, AppError> {
        let record = self
            .registry
            .repo
            .get_agent(agent_id)?
            .ok_or_else(|| DomainError::AgentNotFound(agent_id.clone()))?;
        if record.status() == AgentStatus::Spawning {
            return Err(DomainError::AgentBusy(agent_id.clone()).into());
        }
        if record.info.worktree_of.is_some() {
            return Err(AppError::Workspace(
                "only the owner can merge or discard an attached worktree".into(),
            ));
        }
        let workspace = ProvisionedWorkspace {
            mode: record.info.workspace_mode,
            repo_root: record.info.repo_root,
            cwd: record.info.cwd,
            worktree_branch: record.info.worktree_branch,
        };
        if strategy != MergeStrategy::Discard && workspace.mode != WorkspaceMode::GitWorktree {
            return Err(AppError::Workspace(
                "merge requires a git_worktree workspace".into(),
            ));
        }
        if cleanup {
            let attached = {
                let workers = self.registry.workers();
                let mut attached = Vec::new();
                for (id, worker) in workers.iter() {
                    let borrows_workspace =
                        worker.record.info.worktree_of.as_ref() == Some(agent_id);
                    if (borrows_workspace || id == agent_id) && worker.active_task_id.is_some() {
                        return Err(DomainError::AgentBusy(id.clone()).into());
                    }
                    if borrows_workspace {
                        attached.push(id.clone());
                    }
                }
                attached
            };
            for id in attached {
                self.turns.stop_worker(&id, true).await?;
            }
        }
        // Excludes a new attachment, including one still in its ACP handshake.
        let _access = self.access.merge(agent_id)?;
        if cleanup {
            self.turns.stop_worker(agent_id, true).await?;
        }
        self.workspaces
            .merge_or_discard(&workspace, strategy, cleanup)
            .await
    }

    pub fn list_profiles(&self) -> Vec<ProfileHealth> {
        self.profiles.list_with_health()
    }
}
