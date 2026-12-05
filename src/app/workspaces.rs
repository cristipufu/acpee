use super::commands::*;
use super::workers::{WorkerRegistry, now_epoch_ms};
use crate::domain::agent::{AgentInfo, AgentStatus, RolePreset, WorkspaceMode};
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, WorkItemId, WorkerToken};
use crate::ports::error::AppError;
use crate::ports::profiles::{ProfileCatalog, ProfileHealth};
use crate::ports::runtime::{
    AgentRuntime, LoopbackMcpEndpoint, RuntimeEventSink, SpawnSessionSpec,
};
use crate::ports::work_items::WorkItemMerge;
use crate::ports::workspace::{
    MergeStrategy, ProvisionedWorkspace, SeedReport, WorkspaceManager, WorkspaceMergeOutcome,
};
use std::sync::Arc;

pub struct WorkspaceService {
    pub(super) board: Arc<dyn crate::ports::work_items::WorkItemRepository>,
    pub(super) gate: Arc<tokio::sync::RwLock<()>>,
    pub(super) closing: tokio_util::sync::CancellationToken,
    pub(super) access: super::workspace_access::WorkspaceAccess,
    pub(super) config: OrchestratorConfig,
    pub(super) runtime: Arc<dyn AgentRuntime>,
    pub(super) profiles: Arc<dyn ProfileCatalog>,
    pub(super) registry: Arc<WorkerRegistry>,
    pub(super) callbacks: Arc<dyn RuntimeEventSink>,
    pub(super) workspaces: Arc<dyn WorkspaceManager>,
}
/// The task owns its workspace lease through Git completion, even if the caller disconnects.
pub struct MergeOperation {
    pub attempt: Option<WorkItemMerge>,
    completion: tokio::task::JoinHandle<Result<WorkspaceMergeOutcome, AppError>>,
}

impl MergeOperation {
    pub async fn wait(self) -> Result<WorkspaceMergeOutcome, AppError> {
        self.completion
            .await
            .map_err(|error| AppError::Runtime(error.to_string()))?
    }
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
        let service = self.clone();
        let cancel = tokio_util::sync::CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move { service.run_batch(requests, sender, cancel).await });
        receiver
            .await
            .map_err(|e| AppError::Runtime(e.to_string()))?
    }

    async fn run_batch(
        self: Arc<Self>,
        requests: Vec<SpawnAgentRequest>,
        sender: tokio::sync::oneshot::Sender<Result<Vec<SpawnResult>, AppError>>,
        cancel: tokio_util::sync::CancellationToken,
    ) {
        let _lease = self.gate.read().await;
        if self.closing.is_cancelled() {
            let _ = sender.send(Err(AppError::Runtime("daemon is tearing down".into())));
            return;
        }
        const PARALLEL_SPAWNS: usize = 3;
        let mut results = Vec::with_capacity(requests.len());
        let mut waiting = Vec::new();
        for (index, req) in requests.into_iter().enumerate() {
            match self.reserve(&req) {
                Ok(info) => waiting.push((index, req, info)),
                Err(error) => results.push((
                    index,
                    SpawnResult::Failed {
                        name: req.name,
                        profile: req.profile,
                        error: error.to_string(),
                        seed: SeedReport::skipped("workspace was not created"),
                    },
                )),
            }
        }
        let mut pending = waiting.into_iter();
        let mut running = tokio::task::JoinSet::new();
        loop {
            while !sender.is_closed() && running.len() < PARALLEL_SPAWNS {
                let Some((index, req, info)) = pending.next() else {
                    break;
                };
                let service = self.clone();
                let cancel = cancel.clone();
                running.spawn(async move {
                    let name = req.name.clone();
                    let profile = req.profile.clone();
                    let mut seed = SeedReport::skipped("workspace was not created");
                    let result = match service
                        .spawn_single_agent(req, info.clone(), &cancel, &mut seed)
                        .await
                    {
                        Ok(agent) => SpawnResult::Spawned(agent),
                        Err(error) => {
                            let failure = service
                                .registry
                                .forget_spawn(&info.id)
                                .err()
                                .unwrap_or(error);
                            SpawnResult::Failed {
                                name,
                                profile,
                                error: failure.to_string(),
                                seed,
                            }
                        }
                    };
                    (index, result)
                });
            }
            match running.join_next().await {
                Some(Ok(result)) => results.push(result),
                Some(Err(error)) => tracing::error!(%error, "spawn task failed"),
                None => break,
            }
        }
        for (_, _, info) in pending {
            if let Err(e) = self.registry.forget_spawn(&info.id) {
                tracing::error!(%e,"forget queued spawn");
            }
        }
        results.sort_by_key(|(index, _)| *index);
        let ordered = results.into_iter().map(|(_, result)| result).collect();
        if let Err(Ok(abandoned)) = sender.send(Ok(ordered)) {
            for result in abandoned {
                if let SpawnResult::Spawned(agent) = result
                    && let Err(error) = self.rollback_spawn(&agent.agent_id).await
                {
                    tracing::error!(%error, agent_id=%agent.agent_id, "disconnected spawn rollback failed");
                }
            }
        }
    }

    pub(crate) async fn teardown_lease(
        &self,
        dry_run: bool,
    ) -> tokio::sync::OwnedRwLockWriteGuard<()> {
        if !dry_run {
            self.closing.cancel();
        }
        self.gate.clone().write_owned().await
    }

    async fn rollback_spawn(&self, id: &AgentId) -> Result<(), AppError> {
        let info = self.registry.agent(id)?.info;
        let workspace = ProvisionedWorkspace {
            agent_name: Some(info.name),
            mode: info.workspace_mode,
            owned: info.workspace_owned,
            base: info.workspace_base,
            repo_root: info.repo_root,
            cwd: info.cwd,
            worktree_branch: info.worktree_branch,
        };
        let saved = self.workspaces.preserve_before_stop(&workspace).await;
        // A disconnected coordinator still relinquishes its process on backup failure.
        self.registry.kill(id).await?;
        saved?;
        self.workspaces.rollback(&workspace).await?;
        self.registry.forget_spawn(id)
    }

    fn reserve(&self, req: &SpawnAgentRequest) -> Result<AgentInfo, AppError> {
        let id = AgentId::generate();
        let (mode, repo, cwd, branch) = if let Some(path) = &req.workspace_path {
            if req.workspace_mode.is_some() || req.worktree_of.is_some() {
                return Err(DomainError::InvalidInput("workspace_path already selects a workspace; omit workspace_mode and worktree_of".into()).into());
            }
            let cwd = self.workspaces.existing_directory(path)?;
            let repo = req.repo_root.clone().unwrap_or_else(|| cwd.clone());
            (WorkspaceMode::Shared, repo, cwd, None)
        } else if let Some(builder) = &req.worktree_of {
            let b = self.registry.agent(builder)?.info;
            (WorkspaceMode::Shared, b.repo_root, b.cwd, b.worktree_branch)
        } else {
            let repo = req.repo_root.clone().ok_or_else(|| {
                DomainError::InvalidInput("repo_root is required for a new workspace".into())
            })?;
            let mode = req
                .workspace_mode
                .unwrap_or(if req.role == RolePreset::Builder {
                    WorkspaceMode::GitWorktree
                } else {
                    WorkspaceMode::Shared
                });
            let cwd = self.workspaces.planned_cwd(&repo, &id, mode);
            (
                mode,
                repo,
                cwd,
                (mode == WorkspaceMode::GitWorktree).then(|| format!("acpee/{id}")),
            )
        };
        let info = AgentInfo {
            id,
            name: req.name.clone(),
            profile_id: req.profile.clone(),
            role: req.role,
            group_id: req.group_id.clone(),
            workspace_mode: mode,
            workspace_owned: mode != WorkspaceMode::Shared,
            workspace_base: None,
            worktree_of: req.worktree_of.clone(),
            repo_root: repo,
            cwd,
            worktree_branch: branch,
            acp_session_id: None,
            selection: Default::default(),
            created_at_epoch_ms: now_epoch_ms(),
        };
        self.registry.record_spawning(&info)?;
        Ok(info)
    }

    async fn prepare_workspace(
        &self,
        info: &AgentInfo,
        req: &SpawnAgentRequest,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<
        (
            ProvisionedWorkspace,
            Option<tokio::sync::OwnedRwLockReadGuard<()>>,
        ),
        AppError,
    > {
        let agent = &info.id;
        if req.workspace_path.is_some() {
            return Ok((
                self.workspaces.adopt(&info.repo_root, &info.cwd).await?,
                None,
            ));
        }
        if let Some(builder_id) = &req.worktree_of {
            if req.repo_root.is_some() || req.workspace_mode.is_some() {
                return Err(DomainError::InvalidInput(
                    "worktree_of already selects the workspace; omit repo_root and workspace_mode"
                        .into(),
                )
                .into());
            }
            let attachment = self.access.attach(builder_id)?;
            let builder = self.registry.agent(builder_id)?;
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
            workspace.base = builder.info.workspace_base;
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
        Ok((
            self.workspaces
                .provision_cancellable(root, agent, mode, cancel)
                .await?,
            None,
        ))
    }

    async fn spawn_single_agent(
        self: &Arc<Self>,
        req: SpawnAgentRequest,
        mut info: AgentInfo,
        cancel: &tokio_util::sync::CancellationToken,
        seed: &mut SeedReport,
    ) -> Result<SpawnedAgentSummary, AppError> {
        let profile = self
            .profiles
            .resolve(&req.profile)
            .ok_or_else(|| DomainError::ProfileNotFound(req.profile.clone()))?;

        let agent_id = info.id.clone();
        let (mut provisioned, attachment) = self.prepare_workspace(&info, &req, cancel).await?;
        provisioned.agent_name = Some(info.name.clone());
        *seed = self
            .workspaces
            .seed(&provisioned, req.copy_ignored.as_deref(), cancel)
            .await;

        let worker_token = WorkerToken::generate();
        let spec = SpawnSessionSpec {
            agent_id: agent_id.clone(),
            profile: profile.clone(),
            cwd: provisioned.cwd.clone(),
            system_prompt: req.system_prompt,
            model: req.model,
            effort: req.effort,
            loopback_mcp: LoopbackMcpEndpoint {
                http_url: format!("{}/mcp/worker", self.config.daemon_base_url),
                acpee_executable: self.config.acpee_executable.clone(),
                daemon_base_url: self.config.daemon_base_url.clone(),
                worker_token: worker_token.clone(),
            },
        };

        info.workspace_owned = provisioned.owned;
        info.workspace_mode = provisioned.mode;
        info.workspace_base = provisioned.base.clone();
        info.worktree_branch = provisioned.worktree_branch.clone();
        info.cwd = provisioned.cwd.clone();
        info.repo_root = provisioned.repo_root.clone();
        let sink: Arc<dyn RuntimeEventSink> = self.callbacks.clone();
        let launch = async {
            if cancel.is_cancelled() {
                return Err(AppError::Runtime("spawn cancelled".into()));
            }
            let session = self.runtime.spawn_session(spec, sink).await?;
            self.registry
                .publish(&mut info, attachment, worker_token, session.clone())
                .await?;
            Ok(session.acp_session_id().to_owned())
        };
        let acp_session_id = match launch.await {
            Ok(id) => id,
            Err(error) => {
                let cleanup = self.workspaces.rollback(&provisioned).await;

                cleanup
                    .map_err(|e| AppError::Workspace(format!("{error}; rollback failed: {e}")))?;
                return Err(error);
            }
        };
        let summary = SpawnedAgentSummary {
            agent_id,
            name: info.name,
            profile: info.profile_id,
            role: info.role,
            workspace_mode: info.workspace_mode,
            cwd: info.cwd,
            worktree_branch: info.worktree_branch,
            acp_session_id,
            seed: seed.clone(),
        };

        Ok(summary)
    }

    pub async fn merge_worktree(
        self: &Arc<Self>,
        agent_id: &AgentId,
        strategy: MergeStrategy,
        cleanup: bool,
    ) -> Result<WorkspaceMergeOutcome, AppError> {
        self.start_merge(agent_id, strategy, cleanup, None)
            .await?
            .wait()
            .await
    }

    pub async fn start_merge(
        self: &Arc<Self>,
        agent_id: &AgentId,
        strategy: MergeStrategy,
        cleanup: bool,
        work_item: Option<&WorkItemId>,
    ) -> Result<MergeOperation, AppError> {
        let lease = self.gate.clone().read_owned().await;
        if self.closing.is_cancelled() {
            return Err(AppError::Runtime("daemon is tearing down".into()));
        }
        let attempt = work_item
            .map(|item| self.board.begin_work_item_merge(item, agent_id, strategy))
            .transpose()?;
        let task = attempt.as_ref().map(|record| record.task_id.clone());
        let service = self.clone();
        let agent_id = agent_id.clone();
        let completion = tokio::spawn(async move {
            let _lease = lease;
            let result = service.merge(&agent_id, strategy, cleanup).await;
            if let Some(task) = task
                && let Err(error) = service.board.finish_work_item_merge(&task, result.as_ref())
            {
                let outcome = match &result {
                    Ok(value) => value.summary.clone(),
                    Err(cause) => cause.to_string(),
                };
                tracing::error!(%task, %outcome, %error, "could not record Git result");
                return Err(AppError::Storage(format!(
                    "Git operation returned {outcome}. Could not record the result: {error}. Inspect the repository before retrying."
                )));
            }
            result
        });
        Ok(MergeOperation {
            attempt,
            completion,
        })
    }

    async fn merge(
        &self,
        agent_id: &AgentId,
        strategy: MergeStrategy,
        cleanup: bool,
    ) -> Result<WorkspaceMergeOutcome, AppError> {
        let record = self.registry.agent(agent_id)?;
        if record.status() == AgentStatus::Spawning {
            return Err(DomainError::AgentBusy(agent_id.clone()).into());
        }
        if record.info.worktree_of.is_some() {
            return Err(AppError::Workspace(
                "only the owner can merge or discard an attached worktree".into(),
            ));
        }
        let workspace = ProvisionedWorkspace {
            agent_name: Some(record.info.name),
            mode: record.info.workspace_mode,
            owned: record.info.workspace_owned,
            base: record.info.workspace_base,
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
            let attached = self.registry.attached_sessions(agent_id)?;
            if strategy == MergeStrategy::Discard {
                self.workspaces.preserve_before_stop(&workspace).await?;
            }
            for id in attached {
                self.registry.close_idle(&id).await?;
            }
        }
        // Excludes a new attachment, including one still in its ACP handshake.
        let _access = self.access.merge(agent_id)?;
        if cleanup {
            self.registry.close_idle(agent_id).await?;
        }
        self.workspaces
            .merge_or_discard(&workspace, strategy, cleanup)
            .await
    }

    pub async fn list_profiles(
        &self,
        profile: Option<&str>,
        model: Option<&str>,
        repo_root: Option<&std::path::Path>,
    ) -> Result<Vec<ProfileHealth>, AppError> {
        super::profiles::list_profiles(self.profiles.as_ref(), profile, model, repo_root).await
    }
}
