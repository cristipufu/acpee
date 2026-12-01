mod configuration;
mod observed;
use observed::SessionOutput;
mod settings;
use crate::domain::agent::{ModelSelection, TranscriptEntry, TranscriptKind};
use crate::domain::ids::AgentId;
use crate::domain::interrupt::{PermissionChoice, PermissionChoiceKind};
use crate::infra::harness_executable::HarnessExecutable;
use crate::infra::process_group::{SupervisedProcess, read_bounded_line};
use crate::ports::error::AppError;
use crate::ports::profiles::HarnessProfile;
use crate::ports::runtime::{
    AgentRuntime, IncomingPermissionRequest, PermissionOutcomeDecision, PromptTurnResult,
    RuntimeEventSink, SpawnSessionSpec, WorkerSession,
};
use agent_client_protocol_schema::ProtocolVersion;
use agent_client_protocol_schema::v1::ToolCallStatus;
use agent_client_protocol_schema::v1::{
    ClientCapabilities, ContentBlock, EnvVariable, FileSystemCapabilities, HttpHeader,
    Implementation, InitializeRequest, InitializeResponse, McpServer, McpServerHttp,
    McpServerStdio, NewSessionRequest, NewSessionResponse, PermissionOptionKind, PromptRequest,
    PromptResponse, RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, SessionId, SessionModeId, SessionNotification, SessionUpdate,
    SystemPrompt,
};
use async_trait::async_trait;
pub(super) use configuration::discover_profile_options;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::process::{ChildStdin, Command};
use tokio::sync::{Mutex as AsyncMutex, oneshot, watch};
use tokio::task::JoinHandle;

/// Maximum bytes allowed in a single JSON-RPC line from a child process (16 MiB) to prevent OOM.
const MAX_ACP_LINE_BYTES: usize = 16 * 1024 * 1024;
const ACP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
const PROCESS_REAP_GRACE: Duration = Duration::from_millis(500);

#[derive(Debug, Default)]
pub struct StdioAcpRuntime;

#[async_trait]
impl AgentRuntime for StdioAcpRuntime {
    async fn spawn_session(
        &self,
        spec: SpawnSessionSpec,
        sink: Arc<dyn RuntimeEventSink>,
    ) -> Result<Arc<dyn WorkerSession>, AppError> {
        let session = StdioAcpSession::connect(spec, sink).await?;
        Ok(session)
    }
}

fn configure_worker_environment(cmd: &mut Command, profile: &str) {
    const BASELINE: &[&str] = &[
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "LANG",
        "LC_ALL",
        "TMPDIR",
        "TMP",
        "TEMP",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "SystemRoot",
        "COMSPEC",
        "PATHEXT",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_CACHE_HOME",
        "XDG_STATE_HOME",
    ];
    let profile_vars: &[&str] = match profile {
        "grok" => &["XAI_API_KEY", "GROK_HOME", "GROK_SANDBOX"],
        "claude" => &[
            "ANTHROPIC_API_KEY",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "CLAUDE_CONFIG_DIR",
        ],
        "codex" => &["OPENAI_API_KEY", "CODEX_HOME", "CODEX_CONFIG"],
        "agy" | "gemini" => &[
            "GEMINI_API_KEY",
            "GOOGLE_API_KEY",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "GOOGLE_CLOUD_PROJECT",
            "GEMINI_SANDBOX",
        ],
        "goose" => &["GOOSE_PROVIDER", "GOOSE_MODEL"],
        "opencode" => &[
            "OPENCODE_CONFIG",
            "OPENCODE_CONFIG_DIR",
            "OPENCODE_CONFIG_CONTENT",
        ],
        _ => &[],
    };
    cmd.env_clear();
    for key in BASELINE.iter().chain(profile_vars) {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    if profile == "goose" {
        cmd.env("GOOSE_MODE", "auto");
    }
}

struct PendingRpc {
    method: &'static str,
    model_override: Option<String>,
    reply: oneshot::Sender<Result<Value, String>>,
}
type PendingRpcMap = Arc<Mutex<HashMap<i64, PendingRpc>>>;

/// RAII guard removing a pending JSON-RPC `oneshot::Sender` if the awaiting future is dropped/cancelled.
struct PendingRpcGuard {
    id: i64,
    map: PendingRpcMap,
}

impl Drop for PendingRpcGuard {
    fn drop(&mut self) {
        lock_unpoisoned(&self.map).remove(&self.id);
    }
}

fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

#[derive(Serialize)]
struct OutboundJsonRpcRequest<'a, P: Serialize> {
    jsonrpc: &'static str,
    id: i64,
    method: &'a str,
    params: P,
}

#[derive(Serialize)]
struct OutboundJsonRpcNotification<'a, P: Serialize> {
    jsonrpc: &'static str,
    method: &'a str,
    params: P,
}

#[derive(Serialize)]
struct OutboundJsonRpcResponse<R: Serialize> {
    jsonrpc: &'static str,
    id: Value,
    result: R,
}

#[derive(Serialize)]
struct OutboundJsonRpcError {
    jsonrpc: &'static str,
    id: Value,
    error: JsonRpcErrorObj,
}

#[derive(Serialize)]
struct JsonRpcErrorObj {
    code: i64,
    message: String,
}

#[derive(Deserialize)]
struct RawInboundFrame {
    id: Option<Value>,
    method: Option<String>,
    params: Option<Value>,
    result: Option<Value>,
    error: Option<RawJsonRpcError>,
}

#[derive(Deserialize)]
struct RawJsonRpcError {
    code: i64,
    message: String,
}

pub struct StdioAcpSession {
    agent_id: AgentId,
    owner: Option<std::sync::Weak<dyn RuntimeEventSink>>,
    acp_session_id: SessionId,
    stdin: Arc<AsyncMutex<ChildStdin>>,
    next_id: AtomicI64,
    pending_rpcs: PendingRpcMap,
    output: Arc<SessionOutput>,
    turn_cancel_tx: watch::Sender<u64>,
    process: SupervisedProcess,
    stderr: super::stderr_tail::StderrTail,
    closed: watch::Receiver<bool>,
    reader_task: Mutex<Option<JoinHandle<()>>>,
}

impl StdioAcpSession {
    async fn connect(
        spec: SpawnSessionSpec,
        sink: Arc<dyn RuntimeEventSink>,
    ) -> Result<Arc<Self>, AppError> {
        let mut session = Self::launch(
            &spec.profile,
            &spec.cwd,
            spec.agent_id.clone(),
            Some(sink.clone()),
        )
        .await?;
        let handshake = async {
            let process = super::process_identity::identify(session.process.group_id())?
                .ok_or_else(|| AppError::Runtime("worker exited before initialize".into()))?;
            sink.on_process_started(&spec.agent_id, &process)?;
            session.perform_handshake(&spec).await
        }
        .await;
        match handshake {
            Ok(id) => {
                session.acp_session_id = id;
                Ok(Arc::new(session))
            }
            Err(error) => session.finish(Err(error)).await,
        }
    }

    async fn launch(
        profile: &HarnessProfile,
        cwd: &Path,
        agent_id: AgentId,
        sink: Option<Arc<dyn RuntimeEventSink>>,
    ) -> Result<Self, AppError> {
        let executable = HarnessExecutable::resolve(&profile.command).map_err(AppError::Runtime)?;
        let mut cmd = Command::new(executable.program);
        configure_worker_environment(&mut cmd, &profile.id);
        if let Some((variable, cli)) = executable.cli_environment {
            cmd.env(variable, cli);
        }
        cmd.args(&profile.args).current_dir(cwd);

        let spawned = SupervisedProcess::spawn(cmd).await?;
        let stderr = super::stderr_tail::StderrTail::capture(spawned.stderr);
        let (closed_tx, closed) = watch::channel(false);
        let stdin = Arc::new(AsyncMutex::new(spawned.stdin));
        let pending_rpcs: PendingRpcMap = Arc::new(Mutex::new(HashMap::new()));
        let output = Arc::new(SessionOutput::default());
        let (turn_cancel_tx, turn_cancel_rx) = watch::channel(0u64);

        let reader_stdin = Arc::clone(&stdin);
        let reader_pending = Arc::clone(&pending_rpcs);
        let reader_output = output.clone();
        let owner = sink.as_ref().map(Arc::downgrade);
        let agent_id_for_reader = agent_id.clone();

        let mut stdout = spawned.stdout;
        let reader_handle = tokio::spawn(async move {
            let mut exit_reason: Option<String> = None;
            loop {
                match read_bounded_line(&mut stdout, MAX_ACP_LINE_BYTES).await {
                    Ok(Some(line)) => {
                        if line.trim().is_empty() {
                            continue;
                        }
                        handle_inbound_line(
                            &line,
                            &agent_id_for_reader,
                            &reader_stdin,
                            &reader_pending,
                            &reader_output,
                            sink.as_ref(),
                            turn_cancel_rx.clone(),
                        );
                    }
                    Ok(None) => break,
                    Err(err) => {
                        exit_reason = Some(err.to_string());
                        break;
                    }
                }
            }

            closed_tx.send_replace(true);
            // Fail all in-flight RPCs immediately so no callers hang on EOF.
            let drained: Vec<_> = lock_unpoisoned(&reader_pending)
                .drain()
                .map(|(_, tx)| tx)
                .collect();
            for tx in drained {
                let _ = tx
                    .reply
                    .send(Err("ACP worker process closed stdout".into()));
            }
            if let Some(sink) = sink {
                sink.on_worker_exited(&agent_id_for_reader, exit_reason);
            }
        });

        Ok(Self {
            agent_id,
            owner,
            acp_session_id: SessionId::new("initializing"),
            stdin,
            next_id: AtomicI64::new(1),
            pending_rpcs,
            output,
            turn_cancel_tx,
            process: spawned.process,
            stderr,
            closed,
            reader_task: Mutex::new(Some(reader_handle)),
        })
    }

    async fn finish<T>(&self, result: Result<T, AppError>) -> Result<T, AppError> {
        let cleanup = self.shutdown().await;
        match result {
            Ok(value) => cleanup.map(|()| value),
            Err(error) => {
                let failure = self.stderr.attach(error);
                cleanup.map_err(|e| {
                    AppError::Runtime(format!("{failure}; worker cleanup failed: {e}"))
                })?;
                Err(failure)
            }
        }
    }

    async fn initialize(&self, profile: &HarnessProfile) -> Result<InitializeResponse, AppError> {
        let fs_caps = FileSystemCapabilities::new()
            .read_text_file(profile.client_fs_enabled)
            .write_text_file(profile.client_fs_enabled);
        let client_caps = ClientCapabilities::new()
            .fs(fs_caps)
            .terminal(profile.client_terminal_enabled);

        let init_req = InitializeRequest::new(ProtocolVersion::V1)
            .client_capabilities(client_caps)
            .client_info(Implementation::new("acpee", env!("CARGO_PKG_VERSION")));

        let init_val = self.handshake_request("initialize", &init_req).await?;
        serde_json::from_value(init_val)
            .map_err(|e| AppError::Runtime(format!("invalid `initialize` response: {e}")))
    }

    async fn perform_handshake(&self, spec: &SpawnSessionSpec) -> Result<SessionId, AppError> {
        let init_resp = self.initialize(&spec.profile).await?;
        // Choose HTTP loopback MCP if agent advertises `mcpCapabilities.http`, else mandatory Stdio MCP!
        let loopback_server = if init_resp.agent_capabilities.mcp_capabilities.http {
            McpServer::Http(
                McpServerHttp::new("acpee-worker", &spec.loopback_mcp.http_url).headers(vec![
                    HttpHeader::new(
                        "Authorization",
                        format!("Bearer {}", spec.loopback_mcp.worker_token.expose_secret()),
                    ),
                ]),
            )
        } else {
            McpServer::Stdio(
                McpServerStdio::new("acpee-worker", &spec.loopback_mcp.acpee_executable)
                    .args(vec!["worker-stdio".into()])
                    .env(vec![
                        EnvVariable::new(
                            "ACPEE_DAEMON_URL",
                            spec.loopback_mcp.daemon_base_url.clone(),
                        ),
                        EnvVariable::new(
                            "ACPEE_WORKER_TOKEN",
                            spec.loopback_mcp.worker_token.expose_secret().to_string(),
                        ),
                    ]),
            )
        };

        let mut new_sess_req = NewSessionRequest::new(&spec.cwd).mcp_servers(vec![loopback_server]);
        if let Some(sys) = &spec.system_prompt
            && init_resp
                .agent_capabilities
                .session_capabilities
                .system_prompt
                .is_some()
        {
            new_sess_req = new_sess_req
                .system_prompt(SystemPrompt::new(vec![ContentBlock::from(sys.clone())]));
        }

        let response = self.new_session(&new_sess_req).await?;
        let id = response.session_id;
        self.configure_worker(
            &spec.profile,
            &id,
            response.config_options.unwrap_or_default(),
            response.modes.as_ref(),
            spec.model.as_deref(),
            spec.effort.as_deref(),
        )
        .await?;
        Ok(id)
    }

    async fn new_session(
        &self,
        request: &NewSessionRequest,
    ) -> Result<NewSessionResponse, AppError> {
        let value = self.handshake_request("session/new", request).await?;
        serde_json::from_value(value)
            .map_err(|e| AppError::Runtime(format!("invalid `session/new` response: {e}")))
    }

    async fn handshake_request<P: Serialize>(
        &self,
        method: &'static str,
        params: &P,
    ) -> Result<Value, AppError> {
        tokio::time::timeout(ACP_HANDSHAKE_TIMEOUT, self.send_request(method, params))
            .await
            .map_err(|_| AppError::Runtime(format!("ACP `{method}` timed out")))?
    }

    async fn send_request<P: Serialize>(
        &self,
        method: &'static str,
        params: &P,
    ) -> Result<Value, AppError> {
        self.send_rpc(method, params, None).await
    }

    async fn send_rpc<P: Serialize>(
        &self,
        method: &'static str,
        params: &P,
        model_override: Option<String>,
    ) -> Result<Value, AppError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        lock_unpoisoned(&self.pending_rpcs).insert(
            id,
            PendingRpc {
                method,
                model_override,
                reply: tx,
            },
        );
        let _guard = PendingRpcGuard {
            id,
            map: Arc::clone(&self.pending_rpcs),
        };

        let frame = OutboundJsonRpcRequest {
            jsonrpc: "2.0",
            id,
            method,
            params,
        };
        if *self.closed.borrow() {
            return Err(AppError::Runtime("worker closed stdout".into()));
        }
        write_json_line(&self.stdin, &frame).await?;

        rx.await
            .map_err(|_| AppError::Runtime(format!("ACP request `{method}` cancelled")))?
            .map_err(|e| AppError::Runtime(format!("ACP `{method}` error: {e}")))
    }

    async fn send_notification<P: Serialize>(
        &self,
        method: &'static str,
        params: &P,
    ) -> Result<(), AppError> {
        let frame = OutboundJsonRpcNotification {
            jsonrpc: "2.0",
            method,
            params,
        };
        write_json_line(&self.stdin, &frame).await
    }
}

async fn write_json_line<T: Serialize>(
    stdin: &AsyncMutex<ChildStdin>,
    payload: &T,
) -> Result<(), AppError> {
    let mut encoded = serde_json::to_vec(payload)
        .map_err(|e| AppError::Runtime(format!("JSON encode error: {e}")))?;
    encoded.push(b'\n');
    let mut guard = stdin.lock().await;
    guard
        .write_all(&encoded)
        .await
        .map_err(|e| AppError::Runtime(format!("failed writing to ACP stdin: {e}")))?;
    guard
        .flush()
        .await
        .map_err(|e| AppError::Runtime(format!("failed flushing ACP stdin: {e}")))
}

fn handle_inbound_line(
    line: &str,
    agent_id: &AgentId,
    stdin: &Arc<AsyncMutex<ChildStdin>>,
    pending_rpcs: &PendingRpcMap,
    output: &SessionOutput,
    sink: Option<&Arc<dyn RuntimeEventSink>>,
    mut cancel_rx: watch::Receiver<u64>,
) {
    let Ok(frame) = serde_json::from_str::<RawInboundFrame>(line) else {
        tracing::debug!(%agent_id, "ignoring malformed JSON-RPC frame from worker");
        return;
    };

    match (frame.id, frame.method) {
        // Response to an outbound request sent by `acpee`:
        (Some(id_val), None) => {
            if let Some(id_num) = id_val.as_i64()
                && let Some(rpc) = { lock_unpoisoned(pending_rpcs).remove(&id_num) }
            {
                let result = match frame.error {
                    Some(err) => Err(format!("({}) {}", err.code, err.message)),
                    None => {
                        let value = frame.result.unwrap_or(Value::Null);
                        if let Some(selected) =
                            output.observe_reply(rpc.method, &value, rpc.model_override)
                            && let Some(sink) = sink
                        {
                            sink.on_selection_changed(agent_id, &selected);
                        }
                        Ok(value)
                    }
                };
                let _ = rpc.reply.send(result);
            }
        }
        // Notification from ACP worker (e.g. `session/update`):
        (None, Some(method)) => {
            if let Some(sink) = sink
                && method == "session/update"
                && let Some(params) = frame.params
                && let Ok(notif) = serde_json::from_value::<SessionNotification>(params)
            {
                match notif.update {
                    SessionUpdate::ConfigOptionUpdate(update) => {
                        if let Some(selected) =
                            output.observe_update(&notif.session_id.0, &update.config_options)
                        {
                            sink.on_selection_changed(agent_id, &selected);
                        }
                    }
                    update => dispatch_session_update(agent_id, update, &output.turn_text, sink),
                }
            }
        }
        // Request from ACP worker to client (e.g. `session/request_permission`):
        (Some(req_id), Some(method)) => {
            let stdin_clone = Arc::clone(stdin);
            if method == "session/request_permission" {
                let perm_req = serde_json::from_value::<RequestPermissionRequest>(
                    frame.params.unwrap_or(Value::Null),
                );
                let Ok(perm_req) = perm_req else {
                    tokio::spawn(async move {
                        let error = OutboundJsonRpcError {
                            jsonrpc: "2.0",
                            id: req_id,
                            error: JsonRpcErrorObj {
                                code: -32602,
                                message: "Invalid session/request_permission params".into(),
                            },
                        };
                        let _ = write_json_line(&stdin_clone, &error).await;
                    });
                    return;
                };
                let sink_clone = sink.cloned();
                let agent_id_clone = agent_id.clone();
                // Mark current cancellation generation before awaiting so `session/cancel`
                // immediately resolves pending permission requests with `Cancelled` per ACP spec!
                let _ = cancel_rx.borrow_and_update();
                tokio::spawn(async move {
                    let normalized = normalize_permission_request(&agent_id_clone, &perm_req);
                    let decision = tokio::select! {
                        biased;
                        changed = cancel_rx.changed() => {
                            let _ = changed;
                            PermissionOutcomeDecision::Cancelled
                        }
                        dec = async {
                            match sink_clone {
                                Some(sink) => sink.on_permission_request(normalized).await,
                                None => PermissionOutcomeDecision::Cancelled,
                            }
                        } => dec,
                    };
                    let outcome = match decision {
                        PermissionOutcomeDecision::Cancelled => RequestPermissionOutcome::Cancelled,
                        PermissionOutcomeDecision::SelectedOption { option_id } => {
                            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                                option_id,
                            ))
                        }
                    };
                    let resp = OutboundJsonRpcResponse {
                        jsonrpc: "2.0",
                        id: req_id,
                        result: RequestPermissionResponse::new(outcome),
                    };
                    let _ = write_json_line(&stdin_clone, &resp).await;
                });
            } else {
                // Unknown/unsupported client capability method -> standard JSON-RPC -32601 Method Not Found.
                tokio::spawn(async move {
                    let err_resp = OutboundJsonRpcError {
                        jsonrpc: "2.0",
                        id: req_id,
                        error: JsonRpcErrorObj {
                            code: -32601,
                            message: format!(
                                "client capability `{method}` is disabled in headless mode"
                            ),
                        },
                    };
                    let _ = write_json_line(&stdin_clone, &err_resp).await;
                });
            }
        }
        (None, None) => {}
    }
}

fn dispatch_session_update(
    agent_id: &AgentId,
    update: SessionUpdate,
    turn_text_accumulator: &Mutex<String>,
    sink: &Arc<dyn RuntimeEventSink>,
) {
    let now_ms = now_epoch_ms();
    match update {
        SessionUpdate::AgentMessageChunk(chunk) => {
            if let ContentBlock::Text(text) = chunk.content {
                lock_unpoisoned(turn_text_accumulator).push_str(&text.text);
                sink.on_transcript_entry(
                    agent_id,
                    TranscriptEntry {
                        kind: TranscriptKind::AssistantMessage,
                        text: text.text,
                        timestamp_epoch_ms: now_ms,
                    },
                );
            }
        }
        SessionUpdate::AgentThoughtChunk(chunk) => {
            if let ContentBlock::Text(text) = chunk.content {
                sink.on_transcript_entry(
                    agent_id,
                    TranscriptEntry {
                        kind: TranscriptKind::Thought,
                        text: text.text,
                        timestamp_epoch_ms: now_ms,
                    },
                );
            }
        }
        SessionUpdate::ToolCall(call) => {
            publish_tool_update(
                agent_id,
                &call.tool_call_id.0,
                Some(call.title),
                Some(call.status),
                sink,
            );
        }
        SessionUpdate::ToolCallUpdate(update) => {
            publish_tool_update(
                agent_id,
                &update.tool_call_id.0,
                update.fields.title,
                update.fields.status,
                sink,
            );
        }
        SessionUpdate::Plan(plan) => {
            let rendered = plan
                .entries
                .iter()
                .map(|e| format!("- [{:?}] {}", e.status, e.content))
                .collect::<Vec<_>>()
                .join("\n");
            sink.on_plan_updated(agent_id, rendered);
        }
        _ => {}
    }
}

fn publish_tool_update(
    agent: &AgentId,
    id: &str,
    title: Option<String>,
    status: Option<ToolCallStatus>,
    sink: &Arc<dyn RuntimeEventSink>,
) {
    let finished = matches!(
        status,
        Some(ToolCallStatus::Completed | ToolCallStatus::Failed)
    );
    sink.on_tool_updated(agent, id, title.as_deref(), finished);
    let text = match (title, status) {
        (Some(title), Some(status)) => format!("{title} ({status:?})"),
        (Some(title), None) => title,
        (None, Some(status)) => format!("{id}: {status:?}"),
        (None, None) => return,
    };
    sink.on_transcript_entry(
        agent,
        TranscriptEntry {
            kind: TranscriptKind::ToolCall,
            text,
            timestamp_epoch_ms: now_epoch_ms(),
        },
    );
}

fn declared_command(input: &Value) -> Option<String> {
    let command = input.get("command").or_else(|| input.get("cmd"))?;
    let join_args = |value: &Value| {
        let args = value
            .as_array()?
            .iter()
            .map(Value::as_str)
            .collect::<Option<Vec<_>>>()?;
        shlex::try_join(args).ok()
    };
    if let Some(text) = command.as_str() {
        return match input.get("args") {
            Some(args) => Some(format!("{text} {}", join_args(args)?)),
            None => Some(text.to_owned()),
        };
    }
    join_args(command)
}

fn normalize_permission_request(
    agent_id: &AgentId,
    req: &RequestPermissionRequest,
) -> IncomingPermissionRequest {
    let raw_json = serde_json::to_value(&req.tool_call).unwrap_or(Value::Null);
    let tool_kind = raw_json
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("other")
        .to_string();
    let title = req
        .tool_call
        .fields
        .title
        .clone()
        .unwrap_or_else(|| "tool execution".into());
    let mut target_paths: Vec<_> = req
        .tool_call
        .fields
        .locations
        .as_ref()
        .into_iter()
        .flatten()
        .map(|loc| loc.path.clone())
        .collect();
    let input = req.tool_call.fields.raw_input.as_ref();
    if let Some(input) = input {
        for key in [
            "path",
            "file_path",
            "filePath",
            "cwd",
            "workdir",
            "work_dir",
        ] {
            if let Some(path) = input.get(key).and_then(Value::as_str) {
                target_paths.push(path.into());
            }
        }
        target_paths.sort();
        target_paths.dedup();
    }
    let command_line = input.and_then(declared_command);

    let options = req
        .options
        .iter()
        .map(|opt| PermissionChoice {
            option_id: opt.option_id.0.to_string(),
            label: opt.name.clone(),
            kind: match opt.kind {
                PermissionOptionKind::AllowOnce => PermissionChoiceKind::AllowOnce,
                PermissionOptionKind::AllowAlways => PermissionChoiceKind::AllowAlways,
                PermissionOptionKind::RejectOnce => PermissionChoiceKind::RejectOnce,
                PermissionOptionKind::RejectAlways => PermissionChoiceKind::RejectAlways,
                _ => PermissionChoiceKind::RejectOnce,
            },
        })
        .collect();

    IncomingPermissionRequest {
        agent_id: agent_id.clone(),
        tool_kind,
        title,
        target_paths,
        command_line,
        options,
    }
}

#[async_trait]
impl WorkerSession for StdioAcpSession {
    fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }

    fn model_selection(&self) -> ModelSelection {
        self.output.selection()
    }

    fn acp_session_id(&self) -> &str {
        &self.acp_session_id.0
    }

    fn stderr_tail(&self) -> String {
        self.stderr.text()
    }

    async fn prompt(&self, prompt_text: String) -> Result<PromptTurnResult, AppError> {
        lock_unpoisoned(&self.output.turn_text).clear();

        let req = PromptRequest::new(
            self.acp_session_id.clone(),
            vec![ContentBlock::from(prompt_text)],
        );
        let resp_val = match self.send_request("session/prompt", &req).await {
            Ok(value) => value,
            Err(error) => {
                if *self.closed.borrow() {
                    self.stderr.finish().await;
                }
                return Err(self.stderr.attach(error));
            }
        };
        let resp: PromptResponse = serde_json::from_value(resp_val).map_err(|e| {
            self.stderr.attach(AppError::Runtime(format!(
                "invalid `session/prompt` response: {e}"
            )))
        })?;

        let stop_reason = serde_json::to_value(resp.stop_reason)
            .ok()
            .and_then(|v| v.as_str().map(ToOwned::to_owned))
            .unwrap_or_else(|| "end_turn".into());

        let assistant_text = lock_unpoisoned(&self.output.turn_text).clone();
        Ok(PromptTurnResult {
            stop_reason,
            assistant_text,
        })
    }

    async fn cancel_turn(&self) -> Result<(), AppError> {
        // Bump generation so all pending `session/request_permission` handlers immediately emit `Cancelled`.
        let next_gen = self.turn_cancel_tx.borrow().wrapping_add(1);
        let _ = self.turn_cancel_tx.send(next_gen);

        self.send_notification(
            "session/cancel",
            &json!({ "sessionId": self.acp_session_id.0 }),
        )
        .await
    }

    async fn set_mode(&self, mode_id: String) -> Result<(), AppError> {
        let mode = SessionModeId::new(mode_id);
        let _ = self
            .send_request(
                "session/set_mode",
                &json!({
                    "sessionId": self.acp_session_id.0,
                    "modeId": mode,
                }),
            )
            .await?;
        Ok(())
    }

    async fn set_config_option(&self, config_id: String, value: String) -> Result<(), AppError> {
        let id = if config_id == "model" {
            self.output.model_selector()
        } else {
            config_id
        };
        self.configure_session(&self.acp_session_id, &id, &value)
            .await?;
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), AppError> {
        let next_gen = self.turn_cancel_tx.borrow().wrapping_add(1);
        let _ = self.turn_cancel_tx.send(next_gen);
        self.process.terminate_and_reap(PROCESS_REAP_GRACE).await?;
        if let Some(owner) = self.owner.as_ref().and_then(std::sync::Weak::upgrade) {
            owner.on_process_reaped(&self.agent_id)?;
        }
        self.stderr.finish().await;
        let handle = lock_unpoisoned(&self.reader_task).take();
        if let Some(h) = handle {
            h.abort();
        }
        Ok(())
    }
}

pub(super) fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
