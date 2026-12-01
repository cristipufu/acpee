use crate::app::orchestrator::{
    DispatchPromptItem, DispatchWaitMode, OrchestratorService, SpawnAgentRequest, SteerOperation,
    WakeCondition,
};
use crate::domain::ids::{AgentId, GroupId, InterruptId};
use crate::domain::interrupt::InterruptResolution;
use crate::ports::workspace::MergeStrategy;
use crate::wire::JsonModel;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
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
   - Call `list_profiles` for harness availability or pass profile and optional model to discover supported effort values.
   - Spawn a builder with an absolute repo_root. Use its returned agent_id as worktree_of when spawning a fresh reviewer harness.
   - Call `dispatch_prompts` targeting the builder with `wait_mode: \"until_interrupt_or_done\"`.
   - If the task returns a pending_interrupt, call `resolve_interrupt`, then `await_events` on that agent with `wake_on: \"interrupt_or_all_done\"`. On success the task is `completed` and the builder is `idle`.
   - Ask the reviewer to inspect files in its working directory and call `submit_structured_output`.
   - If `outcome.structured_report.verdict == \"changes_requested\"`, send the reviewer's findings back to the same `builder` (`dispatch_prompts` reuses its multi-turn ACP session!). Once approved, call `merge_worktree` (`strategy: \"merge_no_ff\"`, `cleanup: true`).

2. **Fan-Out Parallel Builders => Reviewers**
   - Call `spawn_agents` with multiple `role: \"builder\"` entries sharing a `group_id` (each automatically gets its own isolated `git_worktree` branch so parallel edits never collide).
   - Call `dispatch_prompts` for all builders in a single call with `wait_mode: \"async\"`.
   - Loop on `await_events(group_id, wake_on: \"interrupt_or_all_done\")`: whenever `pending_interrupts` is non-empty, resolve each interrupt with `resolve_interrupt` and call `await_events` again until every builder is `idle`.
   - Spawn a reviewer on each builder with `worktree_of`. After review, land the verified worktree via `merge_worktree`.
   - For a rolling pool, use `interrupt_or_any_done` to refill one slot at a time. Pass the last returned `seq` as `since_seq` on the next wait.

3. **Multi-Harness Refactor / Security Advisors => Aggregate Findings**
   - Call `spawn_agents` with multiple `role: \"advisor\"` workers across distinct harnesses (e.g. `agy`, `claude`, `codex`, `grok`) sharing a `group_id`. Advisors use the shared repository by default. Give them review instructions.
   - Dispatch the audit prompt (`wait_mode: \"async\"`) asking each advisor to call `submit_structured_output`, await settlement with `await_events`, and synthesize all `structured_report.findings`.

## Handling `pending_interrupts` Safely
- `kind == \"worker_question\"`: The worker called `ask_coordinator` mid-turn. Reply via `resolve_interrupt(action: \"answer\", answer: \"...\")`.
- `kind == \"permission_request\"`: The worker paused on `session/request_permission`.
  - Inspect the harness options. Use `select_option` with its exact `option_id`, or use `allow_once` or `reject`.";

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ListProfilesParams {
    /// Installed profile ID to query for live model and reasoning-effort choices. Omit for a quick inventory.
    pub profile: Option<String>,
    /// With profile, pass a model choice's value to discover which reasoning efforts that model supports.
    pub model: Option<String>,
    /// With profile, pass an absolute project root to include its harness configuration during discovery. Defaults to a temporary directory.
    pub repo_root: Option<std::path::PathBuf>,
}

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
    /// Watch workers given this group_id in spawn_agents. If agent_ids is also supplied, both filters must match.
    #[serde(default)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<String>")]
    pub group_id: Option<GroupId>,
    /// any_event (default) waits for a state transition. For rolling pools, interrupt_or_any_done wakes on a pending interrupt, any watched task completing, failing or being cancelled, or a worker exiting. For a batch, interrupt_or_all_done waits for an interrupt or all watched work to settle. For live progress, any_activity also wakes on coalesced transcript, tool and plan updates.
    #[serde(default)]
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "crate::wire::WakeConditionDto")]
    pub wake_on: WakeCondition,
    /// Pass the previous snapshot's seq to wait for a fresh matching event. Only tasks settled since that cursor include their full outcome. Older settled tasks carry id, agent_id, status and outcome_chars. Omit for a full snapshot, or use inspect_agent to retrieve an older outcome.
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
    /// Return the specified ACP permission option to the harness.
    SelectOption,
    /// Deny a `permission_request` or decline a `worker_question` (include `reason` so the worker can adjust course).
    Reject,
    /// Reply to a `worker_question` from `ask_coordinator` (requires the `answer` field).
    Answer,
}

/// Flat, strict-JSON-Schema-friendly parameters for `resolve_interrupt` (avoids `oneOf` flattening ambiguity).
#[serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ResolveInterruptParams {
    /// Target `interrupt_id` from `pending_interrupts` (e.g. `"int_..."`).
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "String")]
    pub interrupt_id: InterruptId,
    /// How to resolve the pending worker question or permission request.
    pub action: InterruptAction,
    /// Required when `action` is `"answer"`. Exact response text delivered inline to the sub-agent's paused `ask_coordinator` call.
    #[serde(default)]
    pub answer: Option<String>,
    /// Exact harness option ID for the select_option action.
    pub option_id: Option<String>,
    /// Optional explanation for rejecting a request.
    #[serde(default)]
    pub reason: Option<String>,
}

impl ResolveInterruptParams {
    fn into_resolution(self) -> Result<(InterruptId, InterruptResolution), String> {
        let resolution = match self.action {
            InterruptAction::AllowOnce => InterruptResolution::AllowOnce,
            InterruptAction::SelectOption => InterruptResolution::SelectOption {
                option_id: self.option_id.ok_or("select_option requires option_id")?,
            },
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
    /// Pass the original worker's agent_id. For a builder with an attached reviewer, use the builder's ID.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "String")]
    pub agent_id: AgentId,
    /// merge_no_ff merges the worktree branch into repo_root's current branch. cherry_pick applies only the branch tip. Both first commit dirty files on the worktree branch. discard skips integration and, with cleanup enabled, can delete the owned branch even if it has unmerged commits.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "crate::wire::MergeStrategyDto")]
    pub strategy: MergeStrategy,
    /// Defaults to true. Close the idle worker and attached sessions, then remove the owned worktree or clone after integration or discard. On discard, acpee backs up tracked edits and non-ignored new files under `refs/acpee-backup/<agent_id>` before removal. Caller-owned paths and branches stay in place (removes is "nothing"). Pass false to keep sessions and workspace.
    #[serde(default = "default_true")]
    pub cleanup: bool,
}

#[derive(Clone)]
pub struct CoordinatorMcpServer {
    orchestrator: Arc<OrchestratorService>,
    task_manager: TaskManager,
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl CoordinatorMcpServer {
    #[must_use]
    pub fn new(orchestrator: Arc<OrchestratorService>, task_manager: TaskManager) -> Self {
        Self {
            orchestrator,
            task_manager,
            tool_router: Self::tool_router(),
        }
    }

    #[tool(
        name = "list_profiles",
        title = "List ACP Agent Profiles",
        description = "List ACP harnesses and availability. An unavailable profile includes the missing executable and setup instructions in unavailable_reason. Pass profile to query its model and reasoning-effort choices, and optionally model to see that model’s effort choices. Use the returned choice values in spawn_agents.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn list_profiles(
        &self,
        Parameters(params): Parameters<ListProfilesParams>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .orchestrator
            .workspaces
            .list_profiles(
                params.profile.as_deref(),
                params.model.as_deref(),
                params.repo_root.as_deref(),
            )
            .await
        {
            Ok(profiles) => json_result(&profiles),
            Err(error) => Ok(CallToolResult::error(vec![ContentBlock::text(
                error.to_string(),
            )])),
        }
    }

    #[tool(
        name = "spawn_agents",
        title = "Spawn ACP Sub-Agents",
        description = "Start ACP workers. Give a builder repo_root for a new worktree, use workspace_path for a caller-prepared directory, or give a reviewer the builder's agent_id as worktree_of. Each worker can ask the coordinator questions. Results follow input order. An agent_id means the worker started. A top-level error on an entry means that worker failed. Read seed separately for cache preparation. On success, seed contains files, bytes (logical size), reflinked (file count) and millis. Otherwise read seed.skipped or seed.error. A worker can start with a cold cache after a seed error.",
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
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let disconnected = context
            .extensions
            .get::<http::request::Parts>()
            .and_then(|parts| {
                parts
                    .extensions
                    .get::<tokio_util::sync::CancellationToken>()
            })
            .cloned()
            .unwrap_or_default();
        let result = tokio::select! {
            result=self.orchestrator.workspaces.spawn_agents(params.agents)=>result,
            _=context.ct.cancelled()=>Err(crate::ports::error::AppError::Runtime("spawn cancelled".into())),
            _=disconnected.cancelled()=>Err(crate::ports::error::AppError::Runtime("spawn caller disconnected".into())),
        };
        match result {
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
        description = "Wait for watched work and return agents, tasks, pending_interrupts and a seq cursor. Use interrupt_or_any_done to refill a rolling pool or interrupt_or_all_done to wait for a batch. Resolve pending interrupts with resolve_interrupt. Pass the returned seq as since_seq on the next wait to avoid repeating full outcomes. Retrieve an older task's full outcome with inspect_agent on its agent_id.",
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
        description = "Resume a paused worker. Answer questions with answer, or resolve a harness permission request with select_option and its exact option_id, allow_once, or reject. The harness defines the scope of each offered option.",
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
    ) -> Result<CallToolResult, McpError> {
        let (id, resolution) = params
            .into_resolution()
            .map_err(|e| McpError::invalid_params(e, None))?;
        let record = self
            .orchestrator
            .permissions
            .resolve_interrupt(&id, resolution)
            .map_err(|error| McpError::invalid_params(error.to_string(), None))?;
        json_result(&record)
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
        description = "Inspect one worker's activity, pending interrupt, latest structured report, plan, transcript tail and recent stderr. The tasks array includes full prompts and outcomes. Match a task by id to recover an outcome summarized by await_events. Set include_files to list changed filenames.",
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
        description = "Land reviewed changes from a separate registered git worktree on its original branch, including one supplied via workspace_path. A conflict preserves the worktree. Use discard to skip integration. The result's removes field indicates whether cleanup removed a worktree, a clone, or nothing.",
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
