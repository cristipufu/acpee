use super::human_confirmation::HumanConfirmation;
use crate::app::orchestrator::{
    DispatchPromptItem, DispatchWaitMode, OrchestratorService, SpawnAgentRequest, SteerOperation,
    WakeCondition,
};
use crate::domain::ids::{AgentId, GroupId, InterruptId};
use crate::domain::interrupt::{InterruptKind, InterruptResolution};
use crate::ports::workspace::MergeStrategy;
use crate::wire::JsonModel;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::{InputResponses, RequestState};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResponse;
use rmcp::model::{
    CallToolResult, CancelTaskParams, ContentBlock, GetTaskResult, Implementation,
    ServerCapabilities, ServerConfig, UpdateTaskParams,
};
use rmcp::service::RequestContext;
use rmcp::task_manager::TaskManager;
use rmcp::{
    ErrorData as McpError, RoleServer, ServerHandler, schemars, tool, tool_handler, tool_router,
};
use serde::Deserialize;
use serde_json::json;
use serde_with::serde_as;
use std::sync::Arc;
use std::time::Duration;

const COORDINATOR_INSTRUCTIONS: &str = "\
`acpee` orchestrates stateful coding agent harnesses (`agy`, `claude`, `codex`, `grok`, `gemini`, `opencode`, `goose`) over the Agent Client Protocol (ACP).

## Standard Orchestration Playbooks

1. **Builder => Reviewer Pipeline (1-on-1)**
   - Call `list_profiles` if unsure which harnesses are installed (`available: true`).
   - Spawn a builder with an absolute repo_root. Use its returned agent_id as worktree_of when spawning a fresh reviewer harness.
   - Call `dispatch_prompts` targeting the builder with `wait_mode: \"until_interrupt_or_done\"`.
   - If the builder pauses (`status: \"input_required\"` / `pending_interrupt`), call `resolve_interrupt` and then `await_events` until the builder reaches `status: \"completed\"`.
   - Ask the reviewer to inspect files in its working directory and call `submit_structured_output`.
   - If `outcome.structured_report.verdict == \"changes_requested\"`, send the reviewer's findings back to the same `builder` (`dispatch_prompts` reuses its multi-turn ACP session!). Once approved, call `merge_worktree` (`strategy: \"merge_no_ff\"`, `cleanup: true`).

2. **Fan-Out Parallel Builders => Reviewers**
   - Call `spawn_agents` with multiple `role: \"builder\"` entries sharing a `group_id` (each automatically gets its own isolated `git_worktree` branch so parallel edits never collide).
   - Call `dispatch_prompts` for all builders in a single call with `wait_mode: \"async\"`.
   - Loop on `await_events(group_id, wake_on: \"interrupt_or_all_done\")`: whenever `pending_interrupts` is non-empty, resolve each interrupt with `resolve_interrupt` and call `await_events` again until every builder is `idle`.
   - Spawn a reviewer on each builder with `worktree_of`. After review, land the verified worktree via `merge_worktree`.

3. **Multi-Harness Refactor / Security Advisors => Aggregate Findings**
   - Call `spawn_agents` with multiple `role: \"advisor\"` workers across distinct harnesses (e.g. `agy`, `claude`, `codex`, `grok`) sharing a `group_id`. Advisors use the real repository with a read-only ACP permission policy.
   - Dispatch the audit prompt (`wait_mode: \"async\"`) asking each advisor to call `submit_structured_output`, await settlement with `await_events`, and synthesize all `structured_report.findings`.

## Handling `pending_interrupts` Safely
- `kind == \"worker_question\"`: The worker called `ask_coordinator` mid-turn. Reply via `resolve_interrupt(action: \"answer\", answer: \"...\")`.
- `kind == \"permission_request\"`: The worker paused on `session/request_permission`.
  - When `requires_human_elicitation == false` (e.g. running project tests/builds inside the worker's worktree): inspect `command_line` / `target_path` and approve (`\"allow_once\"` or `\"allow_session\"`) or `\"reject\"` on the user's behalf.
  - When `requires_human_elicitation == true` (high-risk ops like `git push`, `gh pr merge`, `curl`, `sudo`, or `.env`/`.ssh` access): DO NOT auto-approve—use `escalate_to_human` to request confirmation through the MCP host.";

/// Parameters for `spawn_agents`.
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct SpawnAgentsParams {
    /// One or more ACP worker specifications to spawn. Pass multiple entries in one call to fan out parallel builders or advisors.
    #[serde_as(as = "Vec<JsonModel>")]
    #[schemars(with = "Vec<crate::wire::SpawnAgentRequestDto>")]
    pub agents: Vec<SpawnAgentRequest>,
}

/// Parameters for `dispatch_prompts`.
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct DispatchPromptsParams {
    /// One or more `(agent_id, prompt)` assignments to start concurrently. Each target agent must currently be `idle`.
    #[serde_as(as = "Vec<JsonModel>")]
    #[schemars(with = "Vec<crate::wire::DispatchPromptItemDto>")]
    pub items: Vec<DispatchPromptItem>,
    /// Execution mode: `"async"` (default — returns `task_id` handles immediately for parallel fan-out; follow up with `await_events`) or `"until_interrupt_or_done"` (blocks until completion or first interrupt; convenient for 1-on-1 sequential turns).
    #[serde(default)]
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "crate::wire::DispatchWaitModeDto")]
    pub wait_mode: DispatchWaitMode,
}

/// Parameters for `await_events`.
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct AwaitEventsParams {
    /// Optional explicit list of `agent_id`s to watch. Omit to watch all agents (or filter by `group_id`).
    #[serde(default)]
    #[serde_as(as = "Option<Vec<JsonModel>>")]
    #[schemars(with = "Option<Vec<String>>")]
    pub agent_ids: Option<Vec<AgentId>>,
    /// Optional cohort `group_id` assigned during `spawn_agents` to watch an entire parallel fan-out batch.
    #[serde(default)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<String>")]
    pub group_id: Option<GroupId>,
    /// Wakeup condition: `"interrupt_or_all_done"` (recommended — returns as soon as any watched agent needs `resolve_interrupt` OR all watched agents finish) or `"any_event"` (returns on the next single state change).
    #[serde(default)]
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "crate::wire::WakeConditionDto")]
    pub wake_on: WakeCondition,
    /// Return only after a matching event newer than this snapshot sequence.
    #[serde(default)]
    pub since_seq: Option<u64>,
    /// Maximum seconds to wait before returning a snapshot with `timed_out: true` (clamped between 1 and 600; defaults to 60). If `timed_out: true` while agents are still `running_turn`, simply call `await_events` again.
    #[serde(default = "default_await_timeout_secs")]
    pub timeout_secs: u64,
}

const fn default_await_timeout_secs() -> u64 {
    60
}

/// Decision action applied by `resolve_interrupt`.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum InterruptAction {
    /// Approve a `permission_request` for this single tool invocation only.
    AllowOnce,
    /// Approve a `permission_request` and remember approval for the same declared command, locations and tool kind for the remainder of this worker's session.
    AllowSession,
    /// Deny a `permission_request` or decline a `worker_question` (include `reason` so the worker can adjust course).
    Reject,
    /// Reply to a `worker_question` from `ask_coordinator` (requires the `answer` field).
    Answer,
    /// Record that human confirmation is required before proceeding (include `reason`).
    EscalateToHuman,
}

/// Flat, strict-JSON-Schema-friendly parameters for `resolve_interrupt` (avoids `oneOf` flattening ambiguity).
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ResolveInterruptParams {
    /// Target `interrupt_id` from `pending_interrupts` (e.g. `"int_..."`).
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "String")]
    pub interrupt_id: InterruptId,
    /// Decision to apply: `"allow_once"`, `"allow_session"`, `"reject"`, `"answer"` (for `worker_question`), or `"escalate_to_human"`.
    pub action: InterruptAction,
    /// Required when `action` is `"answer"`. Exact response text delivered inline to the sub-agent's paused `ask_coordinator` call.
    #[serde(default)]
    pub answer: Option<String>,
    /// Optional explanation when `action` is `"reject"` or `"escalate_to_human"`.
    #[serde(default)]
    pub reason: Option<String>,
}

impl ResolveInterruptParams {
    fn into_resolution(self) -> Result<(InterruptId, InterruptResolution), String> {
        let resolution = match self.action {
            InterruptAction::AllowOnce => InterruptResolution::AllowOnce,
            InterruptAction::AllowSession => InterruptResolution::AllowSession,
            InterruptAction::Reject => InterruptResolution::Reject {
                reason: self.reason,
            },
            InterruptAction::Answer => {
                let text = self
                    .answer
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        "`answer` must be a non-empty string when `action` is `\"answer\"`"
                            .to_string()
                    })?;
                InterruptResolution::Answer { text }
            }
            InterruptAction::EscalateToHuman => InterruptResolution::EscalateToHuman {
                reason: self.reason,
            },
        };
        Ok((self.interrupt_id, resolution))
    }
}

/// Parameters for `steer_or_cancel`.
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct SteerOrCancelParams {
    /// Target `agent_id` to control.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "String")]
    pub agent_id: AgentId,
    /// Control operation: `"cancel_turn"` (abort current prompt turn cleanly), `"set_mode"` (requires `value`), `"switch_model"` (requires `value`), or `"kill_agent"` (terminate process group; leaves worktree intact on disk).
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "crate::wire::SteerOperationDto")]
    pub op: SteerOperation,
    /// Required when `op` is `"set_mode"` (e.g. `"plan"`, `"code"`) or `"switch_model"` (e.g. `"gpt-5.4"`). Omit for `"cancel_turn"` and `"kill_agent"`.
    #[serde(default)]
    pub value: Option<String>,
}

/// Parameters for `inspect_agent`.
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct InspectAgentParams {
    /// Target `agent_id` to inspect.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "String")]
    pub agent_id: AgentId,
    /// Maximum number of recent transcript entries (prompts, assistant messages, thoughts, tool calls) to return from the worker's ring buffer (defaults to 25).
    #[serde(default = "default_transcript_limit")]
    pub transcript_limit: usize,
    /// Whether to list changed filenames in the worker's workspace (defaults to `true`).
    #[serde(default = "default_true")]
    pub include_files: bool,
}

const fn default_transcript_limit() -> usize {
    25
}

const fn default_true() -> bool {
    true
}

/// Parameters for `merge_worktree`.
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct MergeWorktreeParams {
    /// Target `agent_id` of a `git_worktree` builder whose changes have been verified.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "String")]
    pub agent_id: AgentId,
    /// Integration strategy: `"merge_no_ff"` (recommended — commits dirty worktree state onto `acpee/<agent_id>` and merges into `repo_root`), `"cherry_pick"`, or `"discard"` (drop changes). If a conflict occurs, the merge is aborted cleanly and the builder's worktree is preserved.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "crate::wire::MergeStrategyDto")]
    pub strategy: MergeStrategy,
    /// Whether to terminate the builder session and remove its temporary git worktree + branch after a successful merge/discard (defaults to `true`).
    #[serde(default = "default_true")]
    pub cleanup: bool,
}

#[derive(Clone)]
pub struct CoordinatorMcpServer {
    orchestrator: Arc<OrchestratorService>,
    task_manager: TaskManager,
    confirmation: HumanConfirmation,
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl CoordinatorMcpServer {
    #[must_use]
    pub fn new(orchestrator: Arc<OrchestratorService>, task_manager: TaskManager) -> Self {
        Self {
            orchestrator,
            task_manager,
            confirmation: HumanConfirmation::new(),
            tool_router: Self::tool_router(),
        }
    }

    #[tool(
        name = "list_profiles",
        title = "List ACP Agent Profiles",
        description = "Discover all configured coding agent harness profiles (`agy`, `claude`, `codex`, `grok`, `gemini`, `opencode`, `goose`), their default config options, and whether each ACP binary is installed (`available: true`) on PATH. Call this before `spawn_agents` when choosing harnesses.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn list_profiles(&self) -> Result<CallToolResult, McpError> {
        let profiles = self.orchestrator.workspaces.list_profiles();
        json_result(&profiles)
    }

    #[tool(
        name = "spawn_agents",
        title = "Spawn ACP Sub-Agents",
        description = "Launch one or more stateful ACP coding agent sessions (`builder`, `reviewer`, `advisor`, or `custom`). Builders automatically get isolated `git_worktree` branches so parallel workers never overwrite each other. Set worktree_of to the builder ID to launch a reviewer in that directory. Reviewers and advisors use a read-only ACP permission policy. Returns one result per input, containing an agent_id or error. Automatically injects loopback MCP tools (`ask_coordinator`, `submit_structured_output`) into every spawned session.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn spawn_agents(
        &self,
        Parameters(params): Parameters<SpawnAgentsParams>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .orchestrator
            .workspaces
            .spawn_agents(params.agents)
            .await
        {
            Ok(spawned) => json_result(&spawned),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        name = "dispatch_prompts",
        title = "Dispatch Prompts to Sub-Agents",
        description = "Send task instructions to one or more `idle` ACP workers. Use `wait_mode: \"until_interrupt_or_done\"` for 1-on-1 sequential turns (e.g. Builder => Reviewer), or `wait_mode: \"async\"` to fan out across multiple workers in parallel and monitor them with `await_events`. Multi-turn sessions preserve full conversation history across repeated `dispatch_prompts` calls.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn dispatch_prompts(
        &self,
        Parameters(params): Parameters<DispatchPromptsParams>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .orchestrator
            .turns
            .dispatch_prompts(params.items, params.wait_mode)
            .await
        {
            Ok(dispatched) => json_result(&dispatched),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        name = "await_events",
        title = "Await Sub-Agent Events & Interrupts",
        description = "Multiplexed event barrier across running workers (filtered by `agent_ids` or `group_id`). With `wake_on: \"interrupt_or_all_done\"`, blocks until EITHER any worker pauses with a `pending_interrupt` (`permission_request` or `worker_question`) OR all watched workers finish their turns (`completed` / `failed`). Returns agent states, task outcomes (including `structured_report`), and `pending_interrupts`.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn await_events(
        &self,
        Parameters(params): Parameters<AwaitEventsParams>,
    ) -> Result<CallToolResult, McpError> {
        let capped_secs = params.timeout_secs.clamp(1, 600);
        match self
            .orchestrator
            .status
            .await_since(
                params.agent_ids,
                params.group_id,
                params.wake_on,
                params.since_seq,
                Duration::from_secs(capped_secs),
            )
            .await
        {
            Ok(snapshot) => json_result(&snapshot),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        name = "resolve_interrupt",
        title = "Resolve Sub-Agent Permission or Question",
        description = "Unblock a worker paused in `awaiting_interrupt` / `input_required` state. For `kind: \"worker_question\"`, pass `action: \"answer\"` with `answer: \"...\"`. For `kind: \"permission_request\"`, inspect `command_line`, `target_path`, and `requires_human_elicitation`: approve safe worktree actions on the user's behalf (`\"allow_once\"` or `\"allow_session\"`), `\"reject\"` out-of-scope mutations with a `reason`, and use `escalate_to_human` for MCP host confirmation when `requires_human_elicitation: true`. After resolving, call `await_events` to wait for the resumed turn to finish.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn resolve_interrupt(
        &self,
        Parameters(params): Parameters<ResolveInterruptParams>,
        RequestState(state): RequestState,
        InputResponses(responses): InputResponses,
    ) -> Result<CallToolResponse, McpError> {
        let (id, resolution) = params
            .into_resolution()
            .map_err(|e| McpError::invalid_params(e, None))?;
        let failure =
            |e: crate::ports::error::AppError| McpError::invalid_params(e.to_string(), None);
        if let Some(state) = state {
            let approved = self
                .confirmation
                .read_answer(&id, &state, responses.as_ref())?;
            let record = self
                .orchestrator
                .permissions
                .resolve_human_permission(&id, approved)
                .map_err(failure)?;
            return Ok(json_result(&record)?.into());
        }
        let mut record = self
            .orchestrator
            .permissions
            .pending_interrupt(&id)
            .map_err(failure)?;
        if matches!(resolution, InterruptResolution::EscalateToHuman { .. }) {
            record = self
                .orchestrator
                .permissions
                .require_human(&id)
                .map_err(failure)?;
        }
        if matches!(
            record.kind,
            InterruptKind::PermissionRequest {
                requires_human_elicitation: true,
                ..
            }
        ) && matches!(
            resolution,
            InterruptResolution::EscalateToHuman { .. }
                | InterruptResolution::AllowSession
                | InterruptResolution::AllowOnce
        ) {
            return Ok(self.confirmation.request(&record)?.into());
        }
        let record = self
            .orchestrator
            .permissions
            .resolve_interrupt(&id, resolution)
            .map_err(failure)?;
        Ok(json_result(&record)?.into())
    }

    #[tool(
        name = "steer_or_cancel",
        title = "Steer, Reconfigure, or Kill Sub-Agent",
        description = "Control a live worker mid-flight or clean up finished non-worktree workers: `op: \"cancel_turn\"` cooperatively cancels an active prompt turn (`session/cancel`), `op: \"set_mode\"` changes ACP session mode (`value` required), `op: \"switch_model\"` changes model (`value` required), and `op: \"kill_agent\"` terminates and reaps the worker's OS process group.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn steer_or_cancel(
        &self,
        Parameters(params): Parameters<SteerOrCancelParams>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .orchestrator
            .turns
            .steer_or_cancel(&params.agent_id, params.op, params.value)
            .await
        {
            Ok(()) => mcp_json(&json!({ "status": "ok", "agent_id": params.agent_id.as_str() })),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        name = "inspect_agent",
        title = "Inspect Sub-Agent Activity, Plan & Transcript",
        description = "Read on-demand diagnostics for a worker without flooding regular event responses: returns agent status, current tool, pending interrupt, `files_changed`, latest ACP execution `plan`, `latest_report` (`StructuredReport`), and the last `transcript_limit` streamed messages/tool calls.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn inspect_agent(
        &self,
        Parameters(params): Parameters<InspectAgentParams>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .orchestrator
            .status
            .inspect_agent(
                &params.agent_id,
                params.transcript_limit,
                params.include_files,
            )
            .await
        {
            Ok(inspection) => json_result(&inspection),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        name = "merge_worktree",
        title = "Merge or Discard Builder Git Worktree",
        description = "Land or discard a `git_worktree` builder's changes in `repo_root` once review passes. `strategy: \"merge_no_ff\"` auto-commits any uncommitted worktree files onto `acpee/<agent_id>` and merges into `repo_root` (if a conflict occurs, the merge is aborted cleanly and the builder's worktree is preserved for manual or agent conflict resolution). `cleanup: true` (default) shuts down idle attached sessions and the builder, then removes the temporary worktree + branch.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn merge_worktree(
        &self,
        Parameters(params): Parameters<MergeWorktreeParams>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .orchestrator
            .workspaces
            .merge_worktree(&params.agent_id, params.strategy, params.cleanup)
            .await
        {
            Ok(outcome) => json_result(&outcome),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for CoordinatorMcpServer {
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_tasks()
            .build();
        ServerConfig::new(capabilities)
            .with_server_info(Implementation::new("acpee", env!("CARGO_PKG_VERSION")))
            .with_instructions(COORDINATOR_INSTRUCTIONS)
    }

    async fn get_task(
        &self,
        request: rmcp::model::GetTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetTaskResult, McpError> {
        let detailed = self.task_manager.get_task(&request.task_id)?;
        Ok(GetTaskResult::new(detailed))
    }

    async fn update_task(
        &self,
        request: UpdateTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), McpError> {
        let pairs = request
            .input_responses
            .into_iter()
            .collect::<Vec<(String, serde_json::Value)>>();
        self.task_manager.update_task(&request.task_id, pairs)
    }

    async fn cancel_task(
        &self,
        request: CancelTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), McpError> {
        self.task_manager.cancel_task(&request.task_id)
    }
}

pub(super) fn mcp_json<T: serde::Serialize>(val: &T) -> Result<CallToolResult, McpError> {
    let serialized = serde_json::to_string_pretty(val)
        .map_err(|e| McpError::internal_error(format!("serialization error: {e}"), None))?;
    Ok(CallToolResult::success(vec![ContentBlock::text(
        serialized,
    )]))
}

fn json_result<T>(value: &T) -> Result<CallToolResult, McpError>
where
    JsonModel: serde_with::SerializeAs<T>,
{
    mcp_json(&crate::wire::encode(value))
}
