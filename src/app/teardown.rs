use crate::app::orchestrator::{OrchestratorService, SteerOperation};
use crate::domain::agent::{AgentRecord, WorkspaceMode};
use crate::domain::error::DomainError;
use crate::domain::ids::AgentId;
use crate::ports::inventory::{
    BranchCleanup, Removal, WorkspaceInspection, WorkspaceInventory, WorkspaceTarget,
};
use crate::ports::{error::AppError, repository::StateRepository, runtime::ProcessReaper};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
#[derive(Default)]
pub(crate) struct Report {
    pub(crate) agents: Vec<Entry>,
    pub(crate) orphans: Vec<Entry>,
    pub(crate) totals: Totals,
    pub(crate) kept_branches: BTreeSet<String>,
    pub(crate) daemon_stopped: bool,
    pub(crate) draining: bool,
    pub(crate) error: Option<String>,
}
#[derive(Default)]
pub(crate) struct Totals {
    pub(crate) agents: usize,
    pub(crate) with_uncommitted: usize,
    pub(crate) with_unmerged: usize,
}
#[derive(Default)]
pub(crate) struct Entry {
    pub(crate) id: String,
    pub(crate) name: Option<String>,
    pub(crate) profile_id: Option<String>,
    pub(crate) role: Option<String>,
    pub(crate) status: Option<String>,
    pub(crate) workspace_mode: String,
    pub(crate) repo_root: Option<PathBuf>,
    pub(crate) cwd: PathBuf,
    pub(crate) worktree_branch: Option<String>,
    pub(crate) uncommitted_files: Option<usize>,
    pub(crate) unmerged_commits: Option<u64>,
    pub(crate) removes: String,
    pub(crate) deletes_branch: bool,
    pub(crate) would_back_up: bool,
    pub(crate) backup_ref: Option<String>,
    pub(crate) removed: Option<bool>,
    pub(crate) branch_deleted: Option<bool>,
    pub(crate) error: Option<String>,
}
impl Report {
    pub fn failed(&self) -> bool {
        self.error.is_some()
            || self
                .agents
                .iter()
                .chain(&self.orphans)
                .any(|e| e.error.is_some())
    }
    pub fn failure(error: impl ToString) -> Self {
        Self {
            error: Some(error.to_string()),
            ..Default::default()
        }
    }
}
struct Planned {
    row: Entry,
    target: Option<WorkspaceTarget>,
    inspection: WorkspaceInspection,
    orphan: bool,
}

fn footprint(record: &AgentRecord) -> WorkspaceTarget {
    let i = &record.info;
    WorkspaceTarget {
        id: i.id.to_string(),
        name: Some(i.name.clone()),
        owned: i.workspace_owned,
        base: i.workspace_base.clone(),
        mode: i.workspace_mode,
        cwd: i.cwd.clone(),
        repo: i.repo_root.clone(),
        branch: i.worktree_branch.clone(),
    }
}

#[derive(Clone)]
pub(crate) struct Teardown {
    pub inventory: Arc<dyn WorkspaceInventory>,
    pub reaper: Arc<dyn ProcessReaper>,
    pub db: Option<Arc<dyn StateRepository>>,
    pub state_dir: PathBuf,
}

impl Teardown {
    async fn stop_workers(
        &self,
        live: Option<&OrchestratorService>,
        agents: &[AgentRecord],
    ) -> Result<BTreeMap<String, String>, AppError> {
        let mut errors = BTreeMap::new();
        if let Some(live) = live {
            for agent in agents {
                let id = &agent.info.id;
                // Cancellation is advisory. Always attempt the same process-tree kill as the coordinator.
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    live.turns
                        .steer_or_cancel(id, SteerOperation::CancelTurn, None),
                )
                .await;
                match live
                    .turns
                    .steer_or_cancel(id, SteerOperation::KillAgent, None)
                    .await
                {
                    Ok(()) | Err(AppError::Domain(DomainError::AgentNotFound(_))) => {}
                    Err(e) => {
                        errors.insert(id.to_string(), e.to_string());
                    }
                }
            }
        }
        if let Some(db) = &self.db {
            for (id, process) in db.owned_processes()? {
                if let Err(e) = self
                    .reaper
                    .reap(&process)
                    .await
                    .and_then(|()| db.forget_process(&id))
                {
                    errors.insert(id.to_string(), e.to_string());
                }
            }
        }
        Ok(errors)
    }

    pub async fn run(
        &self,
        dry: bool,
        live: Option<&OrchestratorService>,
    ) -> Result<Report, AppError> {
        let _lease = match live {
            Some(s) => Some(s.workspaces.teardown_lease(dry).await),
            None => None,
        };
        let agents = match &self.db {
            Some(db) => db.list_agents()?,
            None => vec![],
        };
        self.inventory.trash_pending(!dry);
        let mut report = Report::default();
        let mut plan = self.collect_workspaces(&agents, &mut report).await;
        if !dry {
            for item in &mut plan {
                self.back_up(item).await;
            }
        }
        let mut errors = if dry {
            BTreeMap::new()
        } else {
            self.stop_workers(live, &agents).await?
        };
        let protected: BTreeSet<_> = agents
            .iter()
            .filter(|a| errors.contains_key(a.info.id.as_str()))
            .map(|a| a.info.cwd.clone())
            .collect();
        for mut item in plan {
            if let Some(error) = errors.remove(&item.row.id) {
                item.row.error = Some(error);
            } else if protected.contains(&item.row.cwd) {
                item.row.error = Some("a worker in this workspace could not be stopped".into());
            }
            if !dry {
                self.apply(&mut item).await;
            }
            if (item.inspection.tip.is_some()
                || item
                    .target
                    .as_ref()
                    .is_some_and(|t| !t.owned && t.mode == WorkspaceMode::GitWorktree))
                && item.row.branch_deleted != Some(true)
                && (!dry || !item.row.deletes_branch)
                && let Some(branch) = &item.row.worktree_branch
            {
                report.kept_branches.insert(branch.clone());
            }
            if item.orphan {
                report.orphans.push(item.row);
            } else {
                report.agents.push(item.row);
            }
        }
        if let Some((id, error)) = errors.into_iter().next() {
            report.error = Some(format!("failed to stop process for {id}: {error}"));
        }
        report.totals = Totals {
            agents: report.agents.len(),
            with_uncommitted: report
                .agents
                .iter()
                .filter(|a| a.uncommitted_files.unwrap_or(0) > 0)
                .count(),
            with_unmerged: report
                .agents
                .iter()
                .filter(|a| a.unmerged_commits.unwrap_or(0) > 0)
                .count(),
        };
        report.draining = self.inventory.trash_pending(false);
        Ok(report)
    }

    async fn collect_workspaces(
        &self,
        agents: &[AgentRecord],
        report: &mut Report,
    ) -> Vec<Planned> {
        let mut plan = Vec::new();
        let mut recorded = BTreeSet::new();
        for agent in agents {
            let i = &agent.info;
            recorded.insert(i.id.to_string());
            let row = Entry {
                name: Some(i.name.clone()),
                profile_id: Some(i.profile_id.clone()),
                role: Some(i.role.as_str().into()),
                status: Some(agent.status().as_str().into()),
                ..Default::default()
            };
            plan.push(self.plan(row, footprint(agent), false).await);
        }

        let known_repos = agents.iter().map(|a| a.info.repo_root.clone()).collect();
        match self.inventory.orphan_ids(&recorded) {
            Ok(orphans) => {
                for (id, folder) in orphans {
                    match self
                        .inventory
                        .orphan_target(&id, &folder, &known_repos)
                        .await
                    {
                        Ok(target) => plan.push(self.plan(Entry::default(), target, true).await),
                        Err(e) => plan.push(Planned {
                            row: Entry {
                                id: id.clone(),
                                cwd: self.state_dir.join(&folder).join(&id),
                                removes: "nothing".into(),
                                error: Some(e.to_string()),
                                ..Default::default()
                            },
                            target: None,
                            inspection: Default::default(),
                            orphan: true,
                        }),
                    }
                }
            }
            Err(e) => report.error = Some(e.to_string()),
        }
        plan
    }
    async fn back_up(&self, item: &mut Planned) {
        if item.row.error.is_none()
            && let Some(target) = &item.target
        {
            match self.inventory.backup(target, &item.inspection).await {
                Ok(Some(reference)) => item.row.backup_ref = Some(reference),
                Ok(None) => {}
                Err(error) => item.row.error = Some(format!("workspace backup failed: {error}")),
            }
        }
    }

    async fn apply(&self, item: &mut Planned) {
        // Recheck identity, branch and content once all writers have stopped.
        if item.row.error.is_none()
            && let Some(target) = &item.target
            && target.owned
        {
            match self.inventory.inspect_target(target).await {
                Ok(view) => item.inspection = view,
                Err(error) => item.row.error = Some(error.to_string()),
            }
        }
        let mut removal = Removal::default();
        if item.row.error.is_none()
            && let Some(target) = &item.target
        {
            let result = self
                .inventory
                .remove_target(
                    target,
                    &item.inspection,
                    BranchCleanup::IfClean,
                    &mut removal,
                )
                .await
                .and_then(|()| {
                    if !item.orphan
                        && let Some(db) = &self.db
                    {
                        db.forget_agent(&AgentId::from_raw(&target.id))?;
                    }
                    Ok(())
                });
            if let Err(e) = result {
                item.row.error = Some(e.to_string());
            }
        }
        if removal.backup_ref.is_some() {
            item.row.backup_ref = removal.backup_ref;
        }
        item.row.removed = Some(removal.removed);
        item.row.branch_deleted = Some(removal.branch_deleted);
    }

    async fn plan(&self, mut row: Entry, target: WorkspaceTarget, orphan: bool) -> Planned {
        row.id = target.id.clone();
        row.cwd = target.cwd.clone();
        row.workspace_mode = target.mode.as_str().into();
        row.repo_root = Some(target.repo.clone());
        row.worktree_branch = target.branch.clone();
        row.removes = "nothing".into();
        let inspection = match self.inventory.inspect_target(&target).await {
            Ok(view) => view,
            Err(e) => {
                row.error = Some(e.to_string());
                Default::default()
            }
        };
        row.deletes_branch = inspection.deletes_branch();
        row.would_back_up =
            target.owned && !inspection.unfinished && inspection.dirty.is_some_and(|n| n > 0);
        row.uncommitted_files = inspection.dirty;
        row.unmerged_commits = inspection.commits;
        if inspection.exists || inspection.registered {
            row.removes = match target.mode {
                WorkspaceMode::GitWorktree => "worktree",
                WorkspaceMode::TempClone => "clone",
                WorkspaceMode::Shared => "nothing",
            }
            .into();
        }
        Planned {
            row,
            target: Some(target),
            inspection,
            orphan,
        }
    }
}
