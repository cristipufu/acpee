use super::*;
use crate::ports::inventory::{WorkspaceInspection, WorkspaceTarget};

impl GitWorkspaceManager {
    pub(super) async fn backup_changes(
        &self,
        target: &WorkspaceTarget,
        view: &WorkspaceInspection,
    ) -> Result<Option<String>, AppError> {
        if !target.owned || !view.exists || view.unfinished || view.dirty == Some(0) {
            return Ok(None);
        }
        let temporary = tempfile::tempdir_in(&self.base_dir)?;
        let index = temporary.path().join("index");
        let cancel = tokio_util::sync::CancellationToken::new();
        let snapshot = async |args: &[&str]| -> Result<String, AppError> {
            let output = self
                .git_with(
                    &target.cwd,
                    args,
                    &cancel,
                    GitOptions {
                        index: Some(&index),
                        ..GitOptions::limited(self.slow_timeout)
                    },
                )
                .await?;
            Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
        };
        let parent = snapshot(&["rev-parse", "--verify", "HEAD^{commit}"]).await?;
        snapshot(&["read-tree", &parent]).await?;
        snapshot(&["add", "-A"]).await?;
        let tree = snapshot(&["write-tree"]).await?;
        if view.dirty.is_none()
            && tree == snapshot(&["rev-parse", &format!("{parent}^{{tree}}")]).await?
        {
            return Ok(None);
        }
        let reference = format!("refs/acpee-backup/{}", target.id);
        // Rechecking after the worker stops often finds exactly the same tree and parent.
        if self
            .run_git(
                &target.repo,
                &["show", "-s", "--format=%T %P", &reference, "--"],
            )
            .await
            .is_ok_and(|value| value.trim() == format!("{tree} {parent}"))
        {
            return Ok(Some(reference));
        }
        let message = format!(
            "acpee backup: {} ({})",
            target.name.as_deref().unwrap_or("orphan"),
            target.id
        );
        let commit = snapshot(&[
            "commit-tree",
            &tree,
            "-p",
            &parent,
            "--no-gpg-sign",
            "-m",
            &message,
        ])
        .await?;
        if target.mode == WorkspaceMode::TempClone {
            let path = target
                .cwd
                .to_str()
                .ok_or_else(|| AppError::Workspace("non-UTF8 clone path".into()))?;
            self.git_with(
                &target.repo,
                &[
                    "-c",
                    "protocol.file.allow=always",
                    "fetch",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--no-recurse-submodules",
                    "--",
                    path,
                    &commit,
                ],
                &cancel,
                GitOptions::limited(self.slow_timeout),
            )
            .await?;
        }
        self.run_git(
            &target.repo,
            &["update-ref", "--create-reflog", &reference, &commit],
        )
        .await?;
        Ok(Some(reference))
    }
}
