use crate::app::teardown::{Report, Teardown};
use crate::infra::{
    git_worktree::GitWorkspaceManager, process_group::OwnedProcessReaper,
    sqlite_repo::SqliteStateRepository,
};
use crate::ports::{error::AppError, repository::StateRepository};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::{path::Path, sync::Arc, time::Duration};

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct Response(#[serde_as(as = "crate::wire::JsonModel")] pub Report);

pub(super) fn service(
    state: &Path,
    git: Arc<GitWorkspaceManager>,
    db: Option<Arc<dyn StateRepository>>,
) -> Teardown {
    Teardown {
        inventory: git,
        db,
        state_dir: state.into(),
        reaper: Arc::new(OwnedProcessReaper),
    }
}
pub(crate) async fn execute(state: &Path, dry: bool) -> Result<Report, AppError> {
    use super::{
        daemon_http::acquire_daemon_lock,
        stdio_shim::{http_request, probe_existing_daemon},
    };
    let Some(state) = (match std::fs::canonicalize(state) {
        Ok(p) => Some(crate::domain::path::strip_windows_verbatim_prefix(&p)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    }) else {
        let git = GitWorkspaceManager::configured(state.to_path_buf())?;
        return Ok(Report {
            draining: crate::ports::inventory::WorkspaceInventory::trash_pending(&git, !dry),
            ..Default::default()
        });
    };
    let lock = state.join("daemon.lock");
    for name in [
        "daemon.lock",
        "daemon.json",
        "acpee.db",
        "acpee.db-wal",
        "acpee.db-shm",
    ] {
        match std::fs::symlink_metadata(state.join(name)) {
            Ok(m) if !m.is_file() || m.file_type().is_symlink() => {
                return Err(AppError::Storage(format!("unexpected state file {name}")));
            }
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let _lease = loop {
        if dry && !lock.try_exists()? {
            break None;
        }
        let lease = if dry {
            let f = std::fs::File::open(&lock)?;
            f.try_lock().map(|()| f).map_err(|error| match error {
                std::fs::TryLockError::WouldBlock => AppError::DaemonAlreadyRunning,
                std::fs::TryLockError::Error(e) => AppError::Io(e),
            })
        } else {
            acquire_daemon_lock(&state)
        };
        match lease {
            Ok(f) => break Some(f),
            Err(AppError::DaemonAlreadyRunning) if tokio::time::Instant::now() < deadline => (),
            Err(e) => return Err(e),
        }
        if let Some(info) = probe_existing_daemon(&state).await {
            let path = if dry {
                "/v1/teardown/preview"
            } else {
                "/v1/teardown/backed-up"
            };
            let (status, body) = http_request(
                http::Method::POST,
                info.bind,
                path,
                Some(info.coordinator_token.expose_secret()),
            )
            .await?;
            if !status.is_success() {
                return Err(AppError::Runtime(format!(
                    "daemon teardown returned HTTP {status}; restart older daemons with acpee 0.4.0 or later for backup-aware teardown"
                )));
            }
            let Response(mut report) =
                serde_json::from_slice(&body).map_err(|e| AppError::Runtime(e.to_string()))?;
            if !dry {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                loop {
                    if std::fs::File::open(&lock)?.try_lock().is_ok() {
                        report.daemon_stopped = true;
                        break;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        report.error = Some("daemon did not release its state directory".into());
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            }
            return Ok(report);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let path = state.join("acpee.db");
    let db: Option<Arc<dyn StateRepository>> = if path.try_exists()? {
        Some(Arc::new(if dry {
            SqliteStateRepository::read_snapshot(&path)?
        } else {
            SqliteStateRepository::open(&path)?
        }))
    } else {
        None
    };
    service(
        &state,
        Arc::new(GitWorkspaceManager::configured(state.clone())?),
        db,
    )
    .run(dry, None)
    .await
}
