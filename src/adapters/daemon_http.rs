use super::teardown::Response as TeardownResponse;
use crate::adapters::mcp_coordinator::CoordinatorMcpServer;
use crate::adapters::mcp_worker::WorkerMcpServer;
use crate::app::orchestrator::{OrchestratorConfig, OrchestratorService};
use crate::app::teardown::{Report, Teardown};
use crate::domain::ids::CoordinatorToken;
use crate::infra::acp_runtime::StdioAcpRuntime;
use crate::infra::git_worktree::GitWorkspaceManager;
use crate::infra::profile_catalog::StaticProfileCatalog;
use crate::infra::sqlite_repo::SqliteStateRepository;
use crate::ports::error::AppError;
use crate::ports::repository::StateRepository;
use axum::extract::{Query, Request, State};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use http::StatusCode;
use rmcp::task_manager::TaskManager;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonDiscoveryInfo {
    pub pid: u32,
    pub bind: SocketAddr,
    pub base_url: String,
    #[serde(with = "discovery_token")]
    pub coordinator_token: CoordinatorToken,
}

#[must_use]
pub fn daemon_info_path(state_dir: &Path) -> PathBuf {
    state_dir.join("daemon.json")
}

#[derive(Clone)]
struct DaemonHttpState {
    orchestrator: Arc<OrchestratorService>,
    bind: SocketAddr,
    orphans: Arc<Vec<PathBuf>>,
    teardown: Teardown,
    shutdown: CancellationToken,
}

fn build_http_router(
    orphans: Vec<PathBuf>,
    teardown: Teardown,
    orchestrator: Arc<OrchestratorService>,
    task_manager: TaskManager,
    bind: SocketAddr,
    cancel_token: CancellationToken,
    token: CoordinatorToken,
) -> Router {
    let coordinator = CoordinatorMcpServer::new(Arc::clone(&orchestrator), task_manager);
    let coord_cfg = StreamableHttpServerConfig::default()
        .with_json_response(true)
        .with_cancellation_token(cancel_token.child_token());
    let coord_service = StreamableHttpService::new(
        move || Ok(coordinator.clone()),
        Arc::new(LocalSessionManager::default()),
        coord_cfg,
    );

    let worker_orch = Arc::clone(&orchestrator);
    let worker_cfg = StreamableHttpServerConfig::default()
        .with_json_response(true)
        .with_cancellation_token(cancel_token.child_token());
    let worker_service = StreamableHttpService::new(
        move || Ok(WorkerMcpServer::new(Arc::clone(&worker_orch))),
        Arc::new(LocalSessionManager::default()),
        worker_cfg,
    );

    let shared = DaemonHttpState {
        orchestrator,
        bind,
        orphans: Arc::new(orphans),
        teardown,
        shutdown: cancel_token,
    };

    Router::new()
        .route("/v1/status", get(status_handler))
        .nest_service("/mcp/coordinator", coord_service)
        .route("/v1/teardown", post(teardown_handler))
        .route("/v1/teardown/backed-up", post(teardown_handler))
        .route("/v1/teardown/preview", post(preview_handler))
        .route_layer(middleware::from_fn_with_state(
            token,
            authenticate_coordinator,
        ))
        .route("/health", get(health_handler))
        .nest_service("/mcp/worker", worker_service)
        .with_state(shared)
}

async fn authenticate_coordinator(
    State(token): State<CoordinatorToken>,
    mut request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let candidate = request
        .headers()
        .get(http::header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, value)| value);
    if candidate.is_some_and(|value| token.verify(value)) {
        let disconnected = CancellationToken::new();
        let guard = disconnected.clone().drop_guard();
        request.extensions_mut().insert(disconnected);
        let response = next.run(request).await;
        // Legacy MCP may return a streaming response before the tool finishes.
        use http_body_util::BodyExt;
        Ok(response.map(|body| {
            axum::body::Body::new(body.map_frame(move |frame| {
                let _keep_alive = &guard;
                frame
            }))
        }))
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn preview_handler(State(state): State<DaemonHttpState>) -> Json<TeardownResponse> {
    Json(TeardownResponse(
        state
            .teardown
            .run(true, Some(&state.orchestrator))
            .await
            .unwrap_or_else(Report::failure),
    ))
}

async fn teardown_handler(State(state): State<DaemonHttpState>) -> Json<TeardownResponse> {
    // Finish an accepted teardown even if the caller disconnects during cleanup.
    Json(TeardownResponse(
        tokio::spawn(async move {
            let report = state
                .teardown
                .run(false, Some(&state.orchestrator))
                .await
                .unwrap_or_else(Report::failure);
            state.shutdown.cancel();
            report
        })
        .await
        .unwrap_or_else(Report::failure),
    ))
}

async fn health_handler(State(state): State<DaemonHttpState>) -> Json<Value> {
    Json(json!({
        "service": "acpee",
        "status": "ok",
        "pid": std::process::id(),
        "bind": state.bind,
        "mcp_spec": "2026-07-28",
    }))
}

#[serde_with::serde_as]
#[derive(Serialize)]
struct StatusResponse {
    #[serde(flatten)]
    #[serde_as(as = "crate::wire::JsonModel")]
    snapshot: crate::app::views::AwaitEventsSnapshot,
    orphans: Vec<PathBuf>,
}

#[derive(Deserialize, Default)]
struct StatusQuery {
    #[serde(default)]
    all: bool,
}

async fn status_handler(
    State(state): State<DaemonHttpState>,
    Query(query): Query<StatusQuery>,
) -> Result<Json<Value>, StatusCode> {
    tokio::task::spawn_blocking(move || {
        let view = state
            .orchestrator
            .status
            .status_snapshot(query.all)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let mut report = serde_json::to_value(StatusResponse {
            snapshot: view.snapshot,
            orphans: state.orphans.as_ref().clone(),
        })
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        super::status::project(
            &mut report,
            query.all,
            Some((view.agent_count, view.task_count)),
        );
        Ok(Json(report))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

pub async fn run_daemon(bind: SocketAddr, state_dir: &Path) -> Result<(), AppError> {
    if !bind.ip().is_loopback() {
        return Err(AppError::Runtime(format!(
            "refusing to bind acpee daemon to non-loopback address `{bind}`"
        )));
    }
    create_state_directory(state_dir)?;

    let canonical =
        crate::domain::path::strip_windows_verbatim_prefix(&std::fs::canonicalize(state_dir)?);
    let state_dir = canonical.as_path();
    let _lease = acquire_daemon_lock(state_dir)?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let actual_addr = listener.local_addr()?;
    let base_url = format!("http://{actual_addr}");

    let db_path = state_dir.join("acpee.db");
    let repo = Arc::new(SqliteStateRepository::open(&db_path)?);
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    for (agent, process) in repo.owned_processes()? {
        crate::infra::process_group::reap_after_crash(&process).await?;
        repo.forget_process(&agent)?;
    }
    let reconciled = repo.reconcile_after_crash(now_ms)?;
    if reconciled > 0 {
        tracing::info!(reconciled, "reconciled stale agent sessions from prior run");
    }

    let acpee_exe = std::env::current_exe()?;

    let git = Arc::new(GitWorkspaceManager::configured(state_dir.to_path_buf())?);
    crate::ports::inventory::WorkspaceInventory::trash_pending(&*git, true);
    let records = repo.list_agents()?;
    let orphans = git
        .sweep_orphans(
            &records.iter().map(|r| r.info.id.to_string()).collect(),
            &records.iter().map(|r| r.info.repo_root.clone()).collect(),
        )
        .await?;
    let teardown = super::teardown::service(state_dir, git.clone(), Some(repo.clone()));
    let orchestrator = OrchestratorService::new(
        OrchestratorConfig {
            daemon_base_url: base_url.clone(),
            acpee_executable: acpee_exe,
        },
        Arc::new(StdioAcpRuntime),
        git,
        repo.clone(),
        Arc::new(StaticProfileCatalog::with_builtins()),
    );
    let task_manager = TaskManager::new();
    let cancel_token = CancellationToken::new();

    let coordinator_token = CoordinatorToken::generate();
    write_daemon_discovery_atomic(
        state_dir,
        &DaemonDiscoveryInfo {
            pid: std::process::id(),
            bind: actual_addr,
            base_url,
            coordinator_token: coordinator_token.clone(),
        },
    )?;

    let router = build_http_router(
        orphans,
        teardown,
        Arc::clone(&orchestrator),
        task_manager.clone(),
        actual_addr,
        cancel_token.clone(),
        coordinator_token,
    );

    tracing::info!(%actual_addr, "acpee daemon ready");
    let maintenance = tokio::spawn(async move {
        const RETENTION: Duration = Duration::from_secs(30 * 24 * 3600);
        let mut interval = tokio::time::interval(Duration::from_secs(3600));
        loop {
            interval.tick().await;
            let cutoff = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .saturating_sub(RETENTION);
            if let Err(error) = repo.prune_terminal_tasks_before(cutoff.as_millis() as i64) {
                tracing::error!(%error, "task retention failed");
            }
        }
    });
    let shutdown_token = cancel_token.clone();
    let serve_res = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! { _=shutdown_signal()=>{}, _=shutdown_token.cancelled()=>{} }
            shutdown_token.cancel();
        })
        .await;

    // Deterministic teardown: cancel HTTP streams, abort task_manager, reap all ACP process groups, remove discovery file.
    maintenance.abort();
    cancel_token.cancel();
    task_manager.shutdown();
    orchestrator.turns.shutdown_all().await;
    let _ = tokio::fs::remove_file(daemon_info_path(state_dir)).await;

    serve_res.map_err(AppError::Io)
}

pub(super) fn create_state_directory(state_dir: &Path) -> Result<(), AppError> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(state_dir)?;
    Ok(())
}

pub(super) fn acquire_daemon_lock(state_dir: &Path) -> Result<std::fs::File, AppError> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(state_dir.join("daemon.lock"))?;
    lock_file(file)
}

/// Test or hold the existing daemon lease without creating state on disk.
pub(super) fn lock_existing_daemon_file(
    state_dir: &Path,
) -> Result<Option<std::fs::File>, AppError> {
    match std::fs::File::open(state_dir.join("daemon.lock")) {
        Ok(file) => lock_file(file).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn lock_file(file: std::fs::File) -> Result<std::fs::File, AppError> {
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => AppError::DaemonAlreadyRunning,
        std::fs::TryLockError::Error(error) => AppError::Io(error),
    })?;
    Ok(file)
}

fn write_daemon_discovery_atomic(
    state_dir: &Path,
    info: &DaemonDiscoveryInfo,
) -> Result<(), AppError> {
    // NamedTempFile creates a private (0600 on Unix) file before writing the secret.
    let mut tmp = tempfile::NamedTempFile::new_in(state_dir)?;
    serde_json::to_writer(&mut tmp, info).map_err(|e| AppError::Storage(e.to_string()))?;
    tmp.flush()?;
    tmp.persist(daemon_info_path(state_dir))
        .map_err(|e| e.error)?;
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() {
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    } else {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

mod discovery_token {
    use crate::domain::ids::CoordinatorToken;
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(
        token: &CoordinatorToken,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(token.expose_secret())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<CoordinatorToken, D::Error> {
        String::deserialize(deserializer).map(CoordinatorToken::from_raw)
    }
}
