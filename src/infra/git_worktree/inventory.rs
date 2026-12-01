use super::*;
use crate::ports::inventory::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::Write;

#[derive(Serialize, Deserialize)]
struct Ownership {
    repo_root: PathBuf,
    workspace_mode: String,
    base: Option<String>,
}

fn invalid(message: impl Into<String>) -> AppError {
    AppError::Workspace(message.into())
}

pub(super) fn valid_id(id: &str) -> bool {
    id.strip_prefix("agt_")
        .is_some_and(|s| s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit()))
}

pub(super) fn normalized(path: &Path) -> PathBuf {
    if let Ok(p) = std::fs::canonicalize(path) {
        return strip_windows_verbatim_prefix(&p);
    }
    if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
        return normalized(parent).join(name);
    }
    path.to_owned()
}

/// Symlinked workspace roots must never turn a cleanup into deletion elsewhere.
fn directory(path: &Path) -> Result<bool, AppError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() && !is_link(&meta) => Ok(true),
        Ok(_) => Err(invalid(format!(
            "expected an owned directory at {}",
            path.display()
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

#[cfg(windows)]
pub(super) fn is_link(meta: &std::fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    meta.file_attributes() & 0x400 != 0
}
#[cfg(not(windows))]
pub(super) fn is_link(meta: &std::fs::Metadata) -> bool {
    meta.file_type().is_symlink()
}

fn bucket(mode: WorkspaceMode) -> &'static str {
    match mode {
        WorkspaceMode::GitWorktree => "worktrees",
        WorkspaceMode::TempClone => "clones",
        WorkspaceMode::Shared => "",
    }
}

impl GitWorkspaceManager {
    fn owner_path(&self, id: &str) -> Result<PathBuf, AppError> {
        if !valid_id(id) {
            return Err(invalid(format!("invalid acpee workspace ID: {id}")));
        }
        let parent = self.base_dir.join("ownership");
        directory(&parent)?;
        Ok(parent.join(id))
    }

    pub(super) async fn reserve_owner(
        &self,
        id: &AgentId,
        mode: WorkspaceMode,
        repo: &Path,
        base: Option<&str>,
    ) -> Result<(), AppError> {
        let parent = self.base_dir.join(bucket(mode));
        directory(&parent)?;
        let cwd = parent.join(id.as_str());
        if std::fs::symlink_metadata(&cwd).is_ok() || self.owner_path(id.as_str())?.try_exists()? {
            return Err(invalid("workspace already exists"));
        }
        if mode == WorkspaceMode::GitWorktree {
            let reference = format!("refs/heads/acpee/{id}");
            if !self
                .run_git(repo, &["for-each-ref", "--format=%(refname)", &reference])
                .await?
                .trim()
                .is_empty()
            {
                return Err(invalid("workspace branch already exists"));
            }
        }
        self.write_owner(id, mode, repo, base)
    }

    pub(super) fn write_owner(
        &self,
        id: &AgentId,
        mode: WorkspaceMode,
        repo: &Path,
        base: Option<&str>,
    ) -> Result<(), AppError> {
        let path = self.owner_path(id.as_str())?;
        let dir = self.base_dir.join("ownership");
        std::fs::create_dir_all(&dir)?;
        let mut file = tempfile::NamedTempFile::new_in(dir)?;
        let owner = Ownership {
            repo_root: repo.to_owned(),
            workspace_mode: mode.as_str().into(),
            base: base.map(str::to_owned),
        };
        serde_json::to_writer(file.as_file_mut(), &owner).map_err(|e| invalid(e.to_string()))?;
        file.flush()?;
        file.persist(path).map_err(|e| e.error)?;
        Ok(())
    }

    fn owner(&self, id: &str) -> Result<Option<Ownership>, AppError> {
        let path = self.owner_path(id)?;
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() && !is_link(&meta) => {
                serde_json::from_slice(&std::fs::read(path)?)
                    .map(Some)
                    .map_err(|e| invalid(e.to_string()))
            }
            Ok(_) => Err(invalid("invalid ownership file")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) fn forget_owner(&self, id: &str) -> Result<(), AppError> {
        match std::fs::remove_file(self.owner_path(id)?) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            result => Ok(result?),
        }
    }

    pub(super) async fn worktree_list(
        &self,
        repo: &Path,
    ) -> Result<Vec<(PathBuf, String)>, AppError> {
        let listing = self
            .run_git(repo, &["worktree", "list", "--porcelain", "-z"])
            .await?;
        let mut entries = Vec::new();
        for block in listing.split("\0\0") {
            let mut fields = block.split('\0');
            if let Some(path) = fields.next().and_then(|f| f.strip_prefix("worktree ")) {
                let branch = fields
                    .find_map(|f| f.strip_prefix("branch refs/heads/"))
                    .unwrap_or_default();
                entries.push((normalized(Path::new(path)), branch.to_owned()));
            }
        }
        Ok(entries)
    }

    async fn dirty_count(&self, cwd: &Path) -> Option<usize> {
        self.run_git(
            cwd,
            &[
                "status",
                "--porcelain=v1",
                "--no-renames",
                "-z",
                "--untracked-files=all",
            ],
        )
        .await
        .ok()
        .map(|s| s.bytes().filter(|b| *b == 0).count())
    }

    async fn inspect(
        &self,
        target: &WorkspaceTarget,
        unfinished: bool,
    ) -> Result<WorkspaceInspection, AppError> {
        let mut view = WorkspaceInspection {
            unfinished,
            ..Default::default()
        };
        if !target.owned {
            let member = self
                .worktree_list(&target.repo)
                .await
                .unwrap_or_default()
                .into_iter()
                .find(|(p, _)| p == &normalized(&target.cwd));
            if let Some((_, branch)) = member {
                view.dirty = self.dirty_count(&target.cwd).await;
                if let Some(base) = &target.base
                    && target.branch.as_deref().is_none_or(|b| b == branch)
                    && !branch.is_empty()
                {
                    view.commits = self
                        .count_unmerged(&target.repo, base, &format!("refs/heads/{branch}"), None)
                        .await;
                }
            }
            return Ok(view);
        }
        let owner = self.owner(&target.id)?;
        let parent = self.base_dir.join(bucket(target.mode));
        directory(&parent)?;
        let expected = normalized(&parent).join(&target.id);
        view.exists = directory(&expected)?;
        if expected != target.cwd && expected != normalized(&target.cwd) {
            return Err(invalid(
                "workspace path does not match the state directory and agent ID",
            ));
        }
        if owner
            .as_ref()
            .is_some_and(|o| o.workspace_mode != target.mode.as_str() || o.repo_root != target.repo)
        {
            return Err(invalid("workspace ownership mismatch"));
        }
        if view.exists && !unfinished {
            let actual = self
                .run_git(&expected, &["rev-parse", "--show-toplevel"])
                .await?;
            if normalized(Path::new(actual.trim())) != expected {
                return Err(invalid(
                    "workspace Git root no longer matches its owned directory",
                ));
            }
            if target.mode == WorkspaceMode::TempClone && !directory(&expected.join(".git"))? {
                return Err(invalid("owned clone is missing its Git directory"));
            }
            view.dirty = self.dirty_count(&expected).await;
        }
        let base = owner.and_then(|o| o.base).or_else(|| target.base.clone());
        if target.mode == WorkspaceMode::TempClone {
            if view.exists
                && let Some(base) = base
            {
                let tip = self
                    .run_git(&expected, &["rev-parse", "--verify", "HEAD"])
                    .await?;
                view.commits = self
                    .count_unmerged(
                        &target.repo,
                        &base,
                        tip.trim(),
                        Some(&expected.join(".git/objects")),
                    )
                    .await;
            }
            return Ok(view);
        }
        let branch = format!("acpee/{}", target.id);
        if target.branch.as_deref() != Some(branch.as_str()) {
            return Err(invalid("unexpected workspace branch"));
        }
        let entries = self.worktree_list(&target.repo).await?;
        for (path, selected) in entries {
            if path == expected {
                if selected != branch && !(unfinished && selected.is_empty()) {
                    return Err(invalid(
                        "owned worktree has switched branches or detached HEAD; preserve it for inspection",
                    ));
                }
                view.registered = true;
            } else if selected == branch {
                view.branch_elsewhere = true;
            }
        }
        if view.exists && !view.registered && !unfinished {
            return Err(invalid("directory is not the registered acpee worktree"));
        }
        let reference = format!("refs/heads/{branch}");
        let refs = self
            .run_git(
                &target.repo,
                &[
                    "for-each-ref",
                    "--format=%(refname) %(objectname)",
                    &reference,
                ],
            )
            .await?;
        view.tip = refs.lines().find_map(|line| {
            line.split_once(' ')
                .filter(|(r, _)| *r == reference)
                .map(|(_, oid)| oid.to_owned())
        });
        if let Some(tip) = &view.tip {
            let base = match base {
                Some(base) => Some(base),
                None => self
                    .run_git(
                        &target.repo,
                        &["reflog", "show", "--format=%H%x09%gs", &reference],
                    )
                    .await
                    .ok()
                    .and_then(|log| {
                        log.lines()
                            .last()?
                            .split_once('\t')
                            .filter(|(_, msg)| msg.starts_with("branch: Created from "))
                            .map(|(oid, _)| oid.into())
                    }),
            };
            if let Some(base) = base {
                view.commits = self.count_unmerged(&target.repo, &base, tip, None).await;
            }
        }
        Ok(view)
    }

    async fn count_unmerged(
        &self,
        repo: &Path,
        base: &str,
        tip: &str,
        alternate_objects: Option<&Path>,
    ) -> Option<u64> {
        if ![40, 64].contains(&base.len()) || !base.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let result = self
            .git_with(
                repo,
                &["rev-list", "--count", tip, "--not", base, "HEAD", "--"],
                &tokio_util::sync::CancellationToken::new(),
                GitOptions {
                    alternate_objects,
                    ..Default::default()
                },
            )
            .await
            .ok()?;
        std::str::from_utf8(&result.stdout)
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    async fn orphan_repository(
        &self,
        cwd: &Path,
        known_repos: &BTreeSet<PathBuf>,
    ) -> Result<PathBuf, AppError> {
        // Older checkouts may have lost their .git pointer before acpee recorded an agent.
        // Look only in repositories already associated with this coordinator.
        let expected = normalized(cwd);
        for candidate in std::iter::once(cwd).chain(known_repos.iter().map(PathBuf::as_path)) {
            if let Ok(entries) = self.worktree_list(candidate).await
                && entries.iter().any(|(path, _)| path == &expected)
                && let Some((repo, _)) = entries.into_iter().next()
            {
                return Ok(repo);
            }
        }
        Err(invalid(
            "cannot identify the originating repository for this orphan",
        ))
    }

    pub async fn sweep_orphans(
        &self,
        recorded: &BTreeSet<String>,
        known_repos: &BTreeSet<PathBuf>,
    ) -> Result<Vec<std::path::PathBuf>, AppError> {
        let mut retained = Vec::new();
        for (id, folder) in self.orphan_ids(recorded)? {
            let path = self.base_dir.join(&folder).join(&id);
            let result = async {
                let target = self.orphan_target(&id, &folder, known_repos).await?;
                if target.mode == WorkspaceMode::GitWorktree
                    && self.lock_reason(&target).await?.as_deref() == Some("initializing")
                {
                    let _registration = self
                        .registration_lease(
                            &target.repo,
                            &tokio_util::sync::CancellationToken::new(),
                        )
                        .await?;
                    let view = self.inspect(&target, true).await?;
                    self.remove_target(
                        &target,
                        &view,
                        BranchCleanup::IfClean,
                        &mut Removal::default(),
                    )
                    .await?;
                    return Ok(true);
                }
                Ok::<_, AppError>(false)
            }
            .await;
            if !matches!(result, Ok(true)) {
                if let Err(e) = result {
                    tracing::warn!(workspace=%path.display(),%e,"retained orphan");
                }
                retained.push(path);
            }
        }
        Ok(retained)
    }

    async fn lock_reason(&self, target: &WorkspaceTarget) -> Result<Option<String>, AppError> {
        let output = self
            .run_git(&target.repo, &["worktree", "list", "--porcelain", "-z"])
            .await?;
        Ok(output.split("\0\0").find_map(|entry| {
            let mut fields = entry.split('\0');
            let matched = fields
                .next()
                .and_then(|f| f.strip_prefix("worktree "))
                .is_some_and(|path| normalized(Path::new(path)) == normalized(&target.cwd));
            matched
                .then(|| {
                    fields.find_map(|f| {
                        f.strip_prefix("locked ")
                            .or_else(|| (f == "locked").then_some(""))
                            .map(str::to_owned)
                    })
                })
                .flatten()
        }))
    }

    pub(super) async fn preserve(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError> {
        if workspace.owned {
            let target = Self::target(workspace)?;
            let view = self.inspect_target(&target).await?;
            self.backup_changes(&target, &view).await?;
        }
        Ok(())
    }

    fn target(workspace: &ProvisionedWorkspace) -> Result<WorkspaceTarget, AppError> {
        let id = workspace
            .cwd
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| invalid("missing workspace ID"))?;
        Ok(WorkspaceTarget {
            id: id.into(),
            name: workspace.agent_name.clone(),
            mode: workspace.mode,
            owned: workspace.owned,
            base: workspace.base.clone(),
            cwd: workspace.cwd.clone(),
            repo: workspace.repo_root.clone(),
            branch: workspace.worktree_branch.clone(),
        })
    }

    pub(super) async fn discard(&self, workspace: &ProvisionedWorkspace) -> Result<(), AppError> {
        if !workspace.owned {
            return Ok(());
        }
        let target = Self::target(workspace)?;
        let view = self.inspect_target(&target).await?;
        let removal = self
            .remove_target(
                &target,
                &view,
                BranchCleanup::Discard,
                &mut Removal::default(),
            )
            .await;
        self.trash_pending(true);
        removal
    }

    pub(super) async fn rollback_incomplete(&self, id: &AgentId) -> Result<(), AppError> {
        let target = self
            .orphan_target(id.as_str(), "ownership", &BTreeSet::new())
            .await?;
        let view = self.inspect(&target, true).await?;
        self.remove_target(
            &target,
            &view,
            BranchCleanup::Discard,
            &mut Removal::default(),
        )
        .await
    }
}

#[async_trait]
impl WorkspaceInventory for GitWorkspaceManager {
    fn orphan_ids(
        &self,
        recorded: &BTreeSet<String>,
    ) -> Result<BTreeSet<(String, String)>, AppError> {
        let mut found = BTreeSet::new();
        for folder in ["worktrees", "clones", "ownership"] {
            let path = self.base_dir.join(folder);
            if !directory(&path)? {
                continue;
            }
            for entry in std::fs::read_dir(path)? {
                let name = entry?.file_name().to_string_lossy().into_owned();
                if !recorded.contains(&name) {
                    found.insert((name, folder.to_string()));
                }
            }
        }
        let physical: BTreeSet<_> = found
            .iter()
            .filter(|(_, dir)| dir != "ownership")
            .map(|(id, _)| id.clone())
            .collect();
        found.retain(|(id, dir)| dir != "ownership" || !physical.contains(id));
        Ok(found)
    }
    async fn orphan_target(
        &self,
        id: &str,
        folder: &str,
        known_repos: &BTreeSet<PathBuf>,
    ) -> Result<WorkspaceTarget, AppError> {
        let owner = self.owner(id)?;
        let mode = if folder == "worktrees"
            || (folder == "ownership"
                && owner
                    .as_ref()
                    .is_some_and(|o| o.workspace_mode == "git_worktree"))
        {
            WorkspaceMode::GitWorktree
        } else {
            WorkspaceMode::TempClone
        };
        let cwd = self.base_dir.join(bucket(mode)).join(id);
        directory(&self.base_dir.join(bucket(mode)))?;
        directory(&cwd)?;
        let repo = match owner {
            Some(o) if o.workspace_mode == mode.as_str() => o.repo_root,
            Some(_) => return Err(invalid("ownership mode mismatch")),
            None if mode == WorkspaceMode::GitWorktree => {
                self.orphan_repository(&cwd, known_repos).await?
            }
            None => return Err(invalid("unrecorded clone has no acpee ownership file")),
        };
        Ok(WorkspaceTarget {
            id: id.into(),
            name: None,
            owned: true,
            base: None,
            mode,
            cwd,
            repo,
            branch: (mode == WorkspaceMode::GitWorktree).then(|| format!("acpee/{id}")),
        })
    }
    async fn inspect_target(
        &self,
        target: &WorkspaceTarget,
    ) -> Result<WorkspaceInspection, AppError> {
        let lock = if target.owned && target.mode == WorkspaceMode::GitWorktree {
            self.lock_reason(target).await?
        } else {
            None
        };
        let mut view = self
            .inspect(
                target,
                target.name.is_none() && lock.as_deref() == Some("initializing"),
            )
            .await?;
        view.locked = lock.is_some();
        Ok(view)
    }
    fn trash_pending(&self, sweep: bool) -> bool {
        self.trash.as_ref().is_some_and(|t| t.pending(sweep))
    }
    async fn backup(
        &self,
        target: &WorkspaceTarget,
        view: &WorkspaceInspection,
    ) -> Result<Option<String>, AppError> {
        self.backup_changes(target, view).await
    }
    async fn remove_target(
        &self,
        target: &WorkspaceTarget,
        view: &WorkspaceInspection,
        policy: BranchCleanup,
        result: &mut Removal,
    ) -> Result<(), AppError> {
        if !target.owned {
            return Ok(());
        }
        result.backup_ref = self
            .backup_changes(target, view)
            .await
            .map_err(|error| invalid(format!("workspace backup failed: {error}")))?;
        let _registration = if target.mode == WorkspaceMode::GitWorktree && !view.unfinished {
            Some(
                self.registration_lease(&target.repo, &tokio_util::sync::CancellationToken::new())
                    .await?,
            )
        } else {
            None
        };
        let owned_path = self.base_dir.join(bucket(target.mode)).join(&target.id);
        if view.exists && !view.unfinished {
            // A worktree-local fsmonitor may keep directory handles open.
            let _ = self
                .git_with(
                    &owned_path,
                    &["fsmonitor--daemon", "stop"],
                    &tokio_util::sync::CancellationToken::new(),
                    GitOptions::limited(Duration::from_secs(1)),
                )
                .await;
        }
        let relocated = if view.exists && !view.unfinished && !view.locked {
            self.trash
                .as_ref()
                .and_then(|trash| trash.relocate(&target.id, &owned_path).ok())
        } else {
            None
        };
        match target.mode {
            WorkspaceMode::Shared => return Ok(()),
            WorkspaceMode::TempClone if view.exists => {
                if relocated.is_none() {
                    tokio::fs::remove_dir_all(&owned_path).await?;
                }
                result.removed = true;
            }
            WorkspaceMode::GitWorktree => {
                if view.registered {
                    let path = owned_path
                        .to_str()
                        .ok_or_else(|| invalid("non-UTF8 worktree path"))?;
                    // Targeted deregistration also handles a missing directory without pruning unrelated worktrees.
                    let args = ["worktree", "remove", "-f", "-f", path];
                    if let Err(error) = self.run_git(&target.repo, &args).await {
                        // An interrupted Git checkout can leave the registration and a
                        // partial directory, without even the .git pointer Git validates.
                        if !view.unfinished {
                            if let Some(trash) = &relocated {
                                std::fs::rename(trash, &owned_path)?;
                            }
                            return Err(error);
                        }
                        if directory(&owned_path)? {
                            tokio::fs::remove_dir_all(&owned_path).await?;
                        }
                        self.run_git(&target.repo, &args).await?;
                    }
                    result.removed = true;
                }
                // A failed checkout may be left without a Git registration.
                if directory(&owned_path)? {
                    tokio::fs::remove_dir_all(&owned_path).await?;
                    result.removed = true;
                }
                // A repository-wide prune can also remove other applications' entries.
                // Run it only when the targeted removal left no unrelated candidates.
                let candidates = self
                    .git_output(
                        &target.repo,
                        &["worktree", "prune", "--dry-run", "--expire", "now"],
                        &tokio_util::sync::CancellationToken::new(),
                    )
                    .await?;
                if candidates.stdout.is_empty() && candidates.stderr.is_empty() {
                    self.run_git(&target.repo, &["worktree", "prune", "--expire", "now"])
                        .await?;
                }
                if (view.deletes_branch()
                    || policy == BranchCleanup::Discard && !view.branch_elsewhere)
                    && let (Some(branch), Some(old)) = (&target.branch, &view.tip)
                {
                    if self
                        .worktree_list(&target.repo)
                        .await?
                        .iter()
                        .any(|(_, b)| b == branch)
                    {
                        return Err(invalid("branch is checked out in another worktree"));
                    }
                    self.run_git(
                        &target.repo,
                        &["update-ref", "-d", &format!("refs/heads/{branch}"), old],
                    )
                    .await?;
                    result.branch_deleted = true;
                }
            }
            _ => {}
        }
        self.forget_owner(&target.id)
    }
}
