//! Authenticate the local endpoint before sending a coordinator token.

use super::{DaemonDiscoveryInfo, http_get};
use crate::adapters::daemon_http::{daemon_info_path, lock_existing_daemon_file};
use crate::ports::error::AppError;
use http::StatusCode;
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;

const HEALTH_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) enum DaemonState {
    Ready(DaemonDiscoveryInfo),
    OwnedWithoutEndpoint,
    Stopped,
}

enum Endpoint {
    Verified(DaemonDiscoveryInfo),
    Missing,
    Invalid(String),
}

pub(super) async fn ready(state_dir: &Path) -> Option<DaemonDiscoveryInfo> {
    match probe_endpoint(state_dir).await {
        Ok(Endpoint::Verified(info)) => Some(info),
        _ => None,
    }
}

pub(super) async fn wait_for_owner(
    state_dir: &Path,
    timeout: Duration,
) -> Result<Option<DaemonDiscoveryInfo>, AppError> {
    tokio::time::timeout(timeout, async {
        loop {
            match discover(state_dir).await? {
                DaemonState::Ready(info) => return Ok(Some(info)),
                DaemonState::Stopped => return Ok(None),
                DaemonState::OwnedWithoutEndpoint => {
                    tokio::time::sleep(super::DISCOVERY_INTERVAL).await
                }
            }
        }
    })
    .await
    .map_err(|_| {
        AppError::Runtime("timed out waiting for the daemon that owns the state directory".into())
    })?
}

pub(super) async fn discover(state_dir: &Path) -> Result<DaemonState, AppError> {
    let unavailable = match probe_endpoint(state_dir).await? {
        Endpoint::Verified(info) => return Ok(DaemonState::Ready(info)),
        Endpoint::Missing => Ok(DaemonState::OwnedWithoutEndpoint),
        Endpoint::Invalid(reason) => Err(AppError::Runtime(reason)),
    };
    // Discovery may be missing during startup, or left behind after a crash.
    match lock_existing_daemon_file(state_dir) {
        Ok(_) => Ok(DaemonState::Stopped),
        Err(AppError::DaemonAlreadyRunning) => unavailable,
        Err(e) => Err(e),
    }
}

async fn probe_endpoint(state_dir: &Path) -> Result<Endpoint, AppError> {
    let raw = match tokio::fs::read(daemon_info_path(state_dir)).await {
        Ok(raw) => raw,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Endpoint::Missing),
        Err(e) => return Err(e.into()),
    };
    let info: DaemonDiscoveryInfo = match serde_json::from_slice(&raw) {
        Ok(info) => info,
        Err(_) => return Ok(Endpoint::Invalid("invalid daemon discovery record".into())),
    };
    if !info.bind.ip().is_loopback() {
        return Ok(Endpoint::Invalid(
            "daemon discovery address is outside loopback".into(),
        ));
    }
    let response = tokio::time::timeout(HEALTH_TIMEOUT, http_get(info.bind, "/health", None))
        .await
        .map_err(|_| {
            AppError::Runtime(format!(
                "daemon health check timed out after {} seconds",
                HEALTH_TIMEOUT.as_secs()
            ))
        })?;
    let (status, body) = match response {
        Err(AppError::Io(e)) if e.kind() == ErrorKind::ConnectionRefused => {
            return Ok(Endpoint::Missing);
        }
        response => response?,
    };
    if status != StatusCode::OK {
        return Ok(Endpoint::Invalid(format!(
            "daemon health check returned HTTP {status}"
        )));
    }
    let verified = serde_json::from_slice::<serde_json::Value>(&body)
        .is_ok_and(|health| health["service"] == "acpee" && health["pid"] == info.pid);
    if !verified {
        return Ok(Endpoint::Invalid(
            "daemon health response does not match discovery".into(),
        ));
    }
    Ok(Endpoint::Verified(info))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::daemon_http::acquire_daemon_lock;
    use crate::adapters::stdio_shim::{ensure_daemon_running, fetch_daemon_status};
    use serde_json::json;

    #[tokio::test]
    async fn stopped_requires_an_unowned_directory_when_discovery_is_missing_or_stale()
    -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let state = temp.path();
        assert_eq!(fetch_daemon_status(state).await?["daemon"], "stopped");
        assert_eq!(state.read_dir()?.count(), 0);
        let lease = acquire_daemon_lock(state)?;
        assert!(fetch_daemon_status(state).await.is_err());
        std::fs::write(daemon_info_path(state), b"malformed")?;
        assert!(fetch_daemon_status(state).await.is_err());
        lease.unlock()?;
        assert_eq!(fetch_daemon_status(state).await?["daemon"], "stopped");
        Ok(())
    }

    #[tokio::test]
    async fn a_stalled_health_check_fails_status_and_attach_without_spawning() -> anyhow::Result<()>
    {
        let temp = tempfile::tempdir()?;
        let state = temp.path();
        let lease = acquire_daemon_lock(state)?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        std::fs::write(
            daemon_info_path(state),
            serde_json::to_vec(&json!({
                "pid":std::process::id(), "bind":addr, "base_url":format!("http://{addr}"),
                "coordinator_token":"discovery-test"
            }))?,
        )?;
        let (status, attach) =
            tokio::join!(fetch_daemon_status(state), ensure_daemon_running(state));
        for error in [status.err(), attach.err()] {
            assert!(
                error.is_some_and(|error| error.to_string().contains("health check timed out"))
            );
        }
        assert!(!crate::adapters::daemon_log::path(state).exists());
        drop(listener);
        assert!(fetch_daemon_status(state).await.is_err());
        lease.unlock()?;
        assert_eq!(fetch_daemon_status(state).await?["daemon"], "stopped");
        Ok(())
    }
}
