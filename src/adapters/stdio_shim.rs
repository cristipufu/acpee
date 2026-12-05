mod discovery;
mod mcp_http;
mod session;

use crate::adapters::daemon_http::DaemonDiscoveryInfo;
use crate::ports::error::AppError;
use bytes::Bytes;
use discovery::{DaemonState, discover};
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use mcp_http::HttpEndpoint;
use session::StdioSession;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::Command;

const DISCOVERY_INTERVAL: Duration = Duration::from_millis(60);
const DEFAULT_DAEMON_BIND: &str = "127.0.0.1:0";
const DAEMON_BOOT_TIMEOUT: Duration = Duration::from_secs(6);

/// Ensures the background `acpee` daemon is running in `state_dir`, spawning it detached if needed.
pub async fn ensure_daemon_running(state_dir: &Path) -> Result<DaemonDiscoveryInfo, AppError> {
    if let Some(info) = discovery::wait_for_owner(state_dir, DAEMON_BOOT_TIMEOUT).await? {
        return Ok(info);
    }

    super::daemon_http::create_state_directory(state_dir)?;
    let log_path = super::daemon_log::path(state_dir);
    // Verify the destination before detaching, so open failures reach the caller.
    super::daemon_log::DaemonLog::open(state_dir)
        .map_err(|e| AppError::Runtime(format!("cannot open {}: {e}", log_path.display())))?;
    let exe = std::env::current_exe()?;
    let mut cmd = Command::new(exe);
    cmd.arg("--state-dir")
        .arg(state_dir)
        .args([
            "daemon",
            "run",
            "--background",
            "--bind",
            DEFAULT_DAEMON_BIND,
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());

    #[cfg(unix)]
    {
        cmd.process_group(0);
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // CREATE_NEW_PROCESS_GROUP (0x0200) | DETACHED_PROCESS (0x0008) | CREATE_NO_WINDOW (0x0800_0000)
        const DETACHED_BACKGROUND_FLAGS: u32 = 0x0000_0200 | 0x0000_0008 | 0x0800_0000;
        cmd.as_std_mut().creation_flags(DETACHED_BACKGROUND_FLAGS);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| AppError::Runtime(format!("failed to auto-spawn acpee daemon: {e}")))?;

    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| AppError::Runtime("missing daemon startup stderr".into()))?;
    let startup_errors = crate::infra::stderr_tail::StderrTail::capture(stderr);
    let deadline = tokio::time::Instant::now() + DAEMON_BOOT_TIMEOUT;
    loop {
        if let Ok(Some(info)) =
            tokio::time::timeout_at(deadline, probe_existing_daemon(state_dir)).await
        {
            return Ok(info);
        }
        if let Some(status) = child.try_wait()?
            && !status.success()
        {
            startup_errors.finish().await;
            let detail = startup_errors.text();
            if !detail.is_empty() {
                use std::io::Write;
                writeln!(
                    super::daemon_log::DaemonLog::open(state_dir)?,
                    "{}",
                    detail.trim_end()
                )?;
            }
            return Err(AppError::Runtime(format!(
                "auto-spawned acpee daemon exited with {status}. See {}",
                log_path.display()
            )));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(AppError::Runtime(format!(
                "timed out waiting for auto-spawned acpee daemon to become healthy. See {}",
                log_path.display()
            )));
        }
        tokio::time::sleep(DISCOVERY_INTERVAL).await;
    }
}

/// Best-effort readiness check for callers already waiting for a daemon.
/// A missed observation carries no information about whether the daemon stopped.
pub async fn probe_existing_daemon(state_dir: &Path) -> Option<DaemonDiscoveryInfo> {
    discovery::ready(state_dir).await
}

/// The CLI uses the same stateless authenticated tool call as an MCP host.
pub(super) async fn board_call(
    state_dir: &Path,
    name: &str,
    arguments: serde_json::Value,
) -> Result<serde_json::Value, AppError> {
    let info = ensure_daemon_running(state_dir).await?;
    let endpoint = HttpEndpoint {
        addr: info.bind,
        path: "/mcp/coordinator",
        bearer_token: Some(info.coordinator_token.expose_secret()),
    };
    let request = serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":name,"arguments":arguments,"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}
    }});
    let reply = endpoint
        .post(&request.to_string(), &request, None, None)
        .await?;
    for frame in reply.frames(&request)? {
        let response: serde_json::Value =
            serde_json::from_str(&frame).map_err(|e| AppError::Runtime(e.to_string()))?;
        if response["id"] != 1 {
            continue;
        }
        if let Some(error) = response["error"]["message"].as_str() {
            return Err(AppError::Runtime(error.into()));
        }
        let result = &response["result"];
        let text = result["content"][0]["text"]
            .as_str()
            .ok_or_else(|| AppError::Runtime("missing board tool result".into()))?;
        if result["isError"] == true {
            return Err(AppError::Runtime(text.into()));
        }
        return serde_json::from_str(text).map_err(|e| AppError::Runtime(e.to_string()));
    }
    Err(AppError::Runtime("missing board tool response".into()))
}

pub async fn fetch_daemon_status(state_dir: &Path) -> Result<serde_json::Value, AppError> {
    fetch_status(state_dir, false).await
}

pub(super) async fn fetch_status(
    state_dir: &Path,
    all: bool,
) -> Result<serde_json::Value, AppError> {
    let info = match discover(state_dir).await? {
        DaemonState::Ready(info) => info,
        DaemonState::OwnedWithoutEndpoint => {
            return Err(AppError::Runtime(
                "daemon state directory is in use but its endpoint is unavailable".into(),
            ));
        }
        DaemonState::Stopped => {
            return Ok(serde_json::json!({
                "daemon": "stopped",
                "hint": "Start via `acpee daemon run` or attach any MCP host to `acpee stdio`."
            }));
        }
    };
    let (status, body) = http_get(
        info.bind,
        if all {
            "/v1/status?all=true"
        } else {
            "/v1/status"
        },
        Some(info.coordinator_token.expose_secret()),
    )
    .await?;
    if !status.is_success() {
        return Err(AppError::Runtime(format!(
            "status request returned HTTP {status}"
        )));
    }
    let mut report = serde_json::from_slice(&body)
        .map_err(|e| AppError::Runtime(format!("invalid status JSON from daemon: {e}")))?;
    super::status::project(&mut report, all, None);
    Ok(report)
}

/// Runs the Coordinator `stdio` shim, auto-spawning the background daemon and bridging
/// newline-delimited JSON-RPC over local HTTP.
pub async fn run_coordinator_stdio_shim(state_dir: &Path) -> Result<(), AppError> {
    let info = ensure_daemon_running(state_dir).await?;
    bridge_stdio_to_http(
        info.bind,
        "/mcp/coordinator",
        Some(info.coordinator_token.expose_secret()),
    )
    .await
}

/// Runs the Worker `worker-stdio` shim using `ACPEE_DAEMON_URL` and `ACPEE_WORKER_TOKEN`
/// environment variables (avoiding secret exposure in `ps` process arguments).
pub async fn run_worker_stdio_shim() -> Result<(), AppError> {
    let daemon_url = std::env::var("ACPEE_DAEMON_URL")
        .map_err(|_| AppError::Runtime("missing ACPEE_DAEMON_URL env".into()))?;
    let token = std::env::var("ACPEE_WORKER_TOKEN")
        .map_err(|_| AppError::Runtime("missing ACPEE_WORKER_TOKEN env".into()))?;
    let host_port = daemon_url
        .strip_prefix("http://")
        .unwrap_or(&daemon_url)
        .trim_end_matches('/');
    let addr: SocketAddr = host_port
        .parse()
        .map_err(|e| AppError::Runtime(format!("invalid ACPEE_DAEMON_URL `{daemon_url}`: {e}")))?;

    bridge_stdio_to_http(addr, "/mcp/worker", Some(&token)).await
}

async fn bridge_stdio_to_http(
    addr: SocketAddr,
    path: &str,
    bearer_token: Option<&str>,
) -> Result<(), AppError> {
    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    let mut stdout = tokio::io::stdout();
    let mut session = StdioSession::new(HttpEndpoint {
        addr,
        path,
        bearer_token,
    });

    let mut queued = std::collections::VecDeque::new();
    loop {
        let line = match queued.pop_front() {
            Some(line) => line,
            None => match lines.next_line().await? {
                Some(line) => line,
                None => break,
            },
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let frame = serde_json::from_str::<serde_json::Value>(trimmed).unwrap_or_default();
        let is_spawn = frame["method"] == "tools/call" && frame["params"]["name"] == "spawn_agents";
        let post = session.forward(trimmed, &frame);
        let response = if is_spawn {
            tokio::pin!(post);
            loop {
                tokio::select! {
                    response = &mut post => break Some(response?),
                    next = lines.next_line() => {
                        let Some(next) = next? else { return Ok(()) };
                        let cancelled = serde_json::from_str::<serde_json::Value>(&next).ok()
                            .is_some_and(|message| message["method"] == "notifications/cancelled"
                                && message["params"]["requestId"] == frame["id"]);
                        if cancelled {
                            break None;
                        }
                        queued.push_back(next);
                    }
                }
            }
        } else {
            Some(post.await?)
        };
        let Some(response) = response else { continue };

        for out_frame in response {
            stdout.write_all(out_frame.as_bytes()).await?;
            stdout.write_all(b"\n").await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}

async fn http_get(
    addr: SocketAddr,
    path: &str,
    token: Option<&str>,
) -> Result<(StatusCode, Bytes), AppError> {
    http_request(Method::GET, addr, path, token).await
}

pub(super) async fn http_request(
    method: Method,
    addr: SocketAddr,
    path: &str,
    token: Option<&str>,
) -> Result<(StatusCode, Bytes), AppError> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(http::header::HOST, addr.to_string());
    if let Some(token) = token {
        builder = builder.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let req = builder
        .body(Full::new(Bytes::new()))
        .map_err(|e| AppError::Runtime(format!("invalid daemon request: {e}")))?;

    let response = send_http(addr, req).await?;
    Ok((response.status(), response.into_body()))
}

/// Own the connection driver until the body is read. Dropping a cancelled
/// request also drops its driver and closes its socket.
async fn send_http(
    addr: SocketAddr,
    req: Request<Full<Bytes>>,
) -> Result<http::Response<Bytes>, AppError> {
    let stream = TcpStream::connect(addr).await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| AppError::Runtime(format!("HTTP handshake failed: {e}")))?;

    let _connection = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let _ = conn.await;
    }));

    let response = sender
        .send_request(req)
        .await
        .map_err(|e| AppError::Runtime(format!("daemon HTTP request failed: {e}")))?;
    let (parts, body) = response.into_parts();
    let bytes = body
        .collect()
        .await
        .map_err(|e| AppError::Runtime(format!("failed reading daemon HTTP body: {e}")))?
        .to_bytes();
    Ok(http::Response::from_parts(parts, bytes))
}
