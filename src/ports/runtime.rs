use crate::domain::agent::{ModelSelection, TranscriptEntry, WorkerProcess};
use crate::domain::ids::{AgentId, WorkerToken};
use crate::domain::interrupt::PermissionChoice;
use crate::ports::error::AppError;
use crate::ports::profiles::HarnessProfile;
use async_trait::async_trait;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct LoopbackMcpEndpoint {
    pub http_url: String,
    pub acpee_executable: PathBuf,
    pub daemon_base_url: String,
    pub worker_token: WorkerToken,
}

#[derive(Debug, Clone)]
pub struct SpawnSessionSpec {
    pub agent_id: AgentId,
    pub profile: HarnessProfile,
    pub cwd: PathBuf,
    pub system_prompt: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub loopback_mcp: LoopbackMcpEndpoint,
}

#[derive(Debug, Clone)]
pub struct IncomingPermissionRequest {
    pub agent_id: AgentId,
    pub tool_kind: String,
    pub title: String,
    pub target_paths: Vec<PathBuf>,
    pub command_line: Option<String>,
    pub options: Vec<PermissionChoice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionOutcomeDecision {
    SelectedOption { option_id: String },
    Cancelled,
}

#[derive(Debug, Clone)]
pub struct PromptTurnResult {
    pub stop_reason: String,
    pub assistant_text: String,
}

/// Callback sink implemented by the Orchestrator / Reactor to receive live events and
/// `session/request_permission` callbacks from active ACP worker subprocesses.
#[async_trait]
pub trait RuntimeEventSink: Send + Sync {
    fn on_process_started(&self, agent: &AgentId, process: &WorkerProcess) -> Result<(), AppError>;
    fn on_process_reaped(&self, agent: &AgentId) -> Result<(), AppError>;

    fn on_selection_changed(&self, agent: &AgentId, selection: &ModelSelection);

    fn on_transcript_entry(&self, agent_id: &AgentId, entry: TranscriptEntry);

    fn on_tool_updated(&self, agent: &AgentId, tool_id: &str, title: Option<&str>, finished: bool);

    fn on_plan_updated(&self, agent_id: &AgentId, plan_markdown: String);

    async fn on_permission_request(
        &self,
        request: IncomingPermissionRequest,
    ) -> PermissionOutcomeDecision;

    fn on_worker_exited(&self, agent_id: &AgentId, reason: Option<String>);
}

/// Handle to a live spawned ACP worker session.
#[async_trait]
pub trait WorkerSession: Send + Sync {
    fn is_closed(&self) -> bool {
        false
    }

    fn stderr_tail(&self) -> String {
        String::new()
    }

    fn acp_session_id(&self) -> &str;

    fn model_selection(&self) -> ModelSelection {
        ModelSelection::default()
    }

    async fn prompt(&self, prompt_text: String) -> Result<PromptTurnResult, AppError>;

    async fn cancel_turn(&self) -> Result<(), AppError>;

    async fn set_mode(&self, mode_id: String) -> Result<(), AppError>;

    async fn set_config_option(&self, config_id: String, value: String) -> Result<(), AppError>;

    /// Gracefully closes the ACP session and terminates + reaps the underlying OS process group.
    async fn shutdown(&self) -> Result<(), AppError>;
}

/// Stops a previously recorded process tree after checking its OS birth identity.
#[async_trait]
pub(crate) trait ProcessReaper: Send + Sync {
    async fn reap(&self, process: &WorkerProcess) -> Result<(), AppError>;
}

/// Factory port that spawns and initializes ACP worker subprocesses.
#[async_trait]
pub trait AgentRuntime: Send + Sync {
    async fn spawn_session(
        &self,
        spec: SpawnSessionSpec,
        sink: Arc<dyn RuntimeEventSink>,
    ) -> Result<Arc<dyn WorkerSession>, AppError>;
}
