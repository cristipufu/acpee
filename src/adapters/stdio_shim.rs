use crate::adapters::daemon_http::{DaemonDiscoveryInfo, daemon_info_path};
use crate::ports::error::AppError;
use bytes::Bytes;
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::Command;

const DEFAULT_DAEMON_BIND: &str = "127.0.0.1:0";
const DAEMON_BOOT_TIMEOUT: Duration = Duration::from_secs(6);

/// Ensures the background `acpee` daemon is running in `state_dir`, spawning it detached if needed.
pub async fn ensure_daemon_running(state_dir: &Path) -> Result<DaemonDiscoveryInfo, AppError> {
    if let Some(info) = probe_existing_daemon(state_dir).await {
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
        if let Some(info) = probe_existing_daemon(state_dir).await {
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
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

pub async fn probe_existing_daemon(state_dir: &Path) -> Option<DaemonDiscoveryInfo> {
    let raw = tokio::fs::read(daemon_info_path(state_dir)).await.ok()?;
    let info: DaemonDiscoveryInfo = serde_json::from_slice(&raw).ok()?;
    daemon_is_live(info.bind, info.pid).await.then_some(info)
}

async fn daemon_is_live(addr: SocketAddr, pid: u32) -> bool {
    if !addr.ip().is_loopback() {
        return false;
    }
    let Ok(Ok((StatusCode::OK, body))) =
        tokio::time::timeout(Duration::from_secs(1), http_get(addr, "/health", None)).await
    else {
        return false;
    };
    serde_json::from_slice::<serde_json::Value>(&body)
        .is_ok_and(|health| health["service"] == "acpee" && health["pid"] == pid)
}

pub async fn fetch_daemon_status(state_dir: &Path) -> Result<serde_json::Value, AppError> {
    fetch_status(state_dir, false).await
}

pub(super) async fn fetch_status(
    state_dir: &Path,
    all: bool,
) -> Result<serde_json::Value, AppError> {
    let Some(info) = probe_existing_daemon(state_dir).await else {
        return Ok(serde_json::json!({
            "daemon": "stopped",
            "hint": "Start via `acpee daemon run` or attach any MCP host to `acpee stdio`."
        }));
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
    let mut session_id: Option<String> = None;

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
        let post = post_mcp_frame(
            addr,
            path,
            trimmed,
            &frame,
            session_id.as_deref(),
            bearer_token,
        );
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

        if let Some(id) = response.session_id {
            session_id = Some(id);
        }
        for out_frame in response.jsonrpc_frames {
            stdout.write_all(out_frame.as_bytes()).await?;
            stdout.write_all(b"\n").await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}

struct McpHttpPostResult {
    session_id: Option<String>,
    jsonrpc_frames: Vec<String>,
}

async fn post_mcp_frame(
    addr: SocketAddr,
    path: &str,
    body: &str,
    frame: &serde_json::Value,
    session_id: Option<&str>,
    bearer_token: Option<&str>,
) -> Result<McpHttpPostResult, AppError> {
    let stream = TcpStream::connect(addr).await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| AppError::Runtime(format!("HTTP handshake to daemon failed: {e}")))?;

    let _connection = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let _ = conn.await;
    }));

    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(http::header::HOST, addr.to_string())
        .header(http::header::CONTENT_TYPE, "application/json")
        .header(http::header::ACCEPT, "application/json, text/event-stream");

    if let Some(version) =
        frame["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"].as_str()
    {
        builder = builder.header("MCP-Protocol-Version", version);
    }
    if let Some(method) = frame["method"].as_str() {
        builder = builder.header("Mcp-Method", method);
    }
    if let Some(name) = frame["params"]["name"].as_str() {
        builder = builder.header("Mcp-Name", name);
    }

    if let Some(sid) = session_id {
        builder = builder.header("Mcp-Session-Id", sid);
    }
    if let Some(token) = bearer_token {
        builder = builder.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }

    let req = builder
        .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
        .map_err(|e| AppError::Runtime(format!("invalid HTTP request: {e}")))?;

    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| AppError::Runtime(format!("daemon HTTP request failed: {e}")))?;

    let status = resp.status();
    let (parts, body) = resp.into_parts();
    let session_id = parts
        .headers
        .get("mcp-session-id")
        .filter(|_| status.is_success())
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned);
    let content_type = parts
        .headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let collected = body
        .collect()
        .await
        .map_err(|e| AppError::Runtime(format!("failed reading daemon HTTP body: {e}")))?
        .to_bytes();

    Ok(McpHttpPostResult {
        session_id,
        jsonrpc_frames: stdio_response_frames(frame, status, content_type, &collected)?,
    })
}

fn is_jsonrpc_notification(frame: &serde_json::Value) -> bool {
    frame["jsonrpc"] == "2.0"
        && frame["method"].is_string()
        && frame.get("id").is_none()
        && frame
            .get("params")
            .is_none_or(|params| params.is_object() || params.is_array())
}

fn stdio_response_frames(
    frame: &serde_json::Value,
    status: StatusCode,
    content_type: &str,
    body: &[u8],
) -> Result<Vec<String>, AppError> {
    if status == StatusCode::ACCEPTED {
        return Ok(Vec::new());
    }
    if is_jsonrpc_notification(frame) {
        if status == StatusCode::BAD_REQUEST {
            tracing::warn!(method = %frame["method"], %status, "daemon rejected MCP notification");
            return Ok(Vec::new());
        }
        return Err(AppError::Runtime(format!(
            "unexpected HTTP {status} for MCP notification"
        )));
    }

    let text = String::from_utf8_lossy(body);
    if content_type.contains("text/event-stream") {
        return Ok(extract_sse_data_frames(&text));
    }
    let compact = text.trim();
    if compact.is_empty() {
        return Ok(Vec::new());
    }
    let response: serde_json::Value = serde_json::from_str(compact).map_err(|_| {
        AppError::Runtime(format!("daemon returned non-JSON response (HTTP {status})"))
    })?;
    Ok(vec![response.to_string()])
}

fn extract_sse_data_frames(sse_body: &str) -> Vec<String> {
    let mut frames = Vec::new();
    let mut current_data = Vec::new();
    for line in sse_body.lines() {
        if line.is_empty() {
            if !current_data.is_empty() {
                let joined = current_data.join("\n");
                if !joined.trim().is_empty() {
                    frames.push(joined);
                }
                current_data.clear();
            }
        } else if let Some(rest) = line.strip_prefix("data:") {
            current_data.push(rest.trim_start().to_string());
        }
    }
    if !current_data.is_empty() {
        let joined = current_data.join("\n");
        if !joined.trim().is_empty() {
            frames.push(joined);
        }
    }
    frames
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
    let stream = TcpStream::connect(addr).await?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| AppError::Runtime(format!("HTTP handshake failed: {e}")))?;

    let _connection = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        let _ = conn.await;
    }));

    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(http::header::HOST, addr.to_string());
    if let Some(token) = token {
        builder = builder.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let req = builder
        .body(Full::new(Bytes::new()))
        .map_err(|e| AppError::Runtime(format!("invalid GET request: {e}")))?;

    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| AppError::Runtime(format!("GET `{path}` failed: {e}")))?;
    let status = resp.status();
    let body = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| AppError::Runtime(format!("body read error: {e}")))?
        .to_bytes();
    Ok((status, body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_notification_discards_the_http_bad_request_body() -> Result<(), AppError> {
        let notification = json!({"jsonrpc":"2.0","method":"example"});
        let error =
            json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}});
        let body = error.to_string();
        let decode = |frame: &serde_json::Value, status| {
            stdio_response_frames(frame, status, "application/json", body.as_bytes())
        };
        assert!(decode(&notification, StatusCode::BAD_REQUEST)?.is_empty());
        for frame in [
            json!({"jsonrpc":"2.0","method":"example","id":null}),
            json!({"jsonrpc":"2.0","method":"example","params":false}),
        ] {
            assert_eq!(decode(&frame, StatusCode::BAD_REQUEST)?, [body.as_str()]);
        }
        assert!(decode(&notification, StatusCode::UNAUTHORIZED).is_err());
        assert!(decode(&notification, StatusCode::INTERNAL_SERVER_ERROR).is_err());
        Ok(())
    }
}
