use super::JsonModel;
use crate::app::{orchestrator::*, views::*};
use crate::domain::{agent::*, ids::*, interrupt::*, task::*};
use crate::ports::workspace::SeedReport;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::path::PathBuf;
/// Specification for a single ACP worker session to launch via `spawn_agents`.
#[serde_as]
#[derive(Deserialize, JsonSchema)]
#[serde(remote = "SpawnAgentRequest")]
#[schemars(rename = "SpawnAgentRequest")]
pub(crate) struct SpawnAgentRequestDto {
    /// Human-readable label for this worker (e.g. `"auth-builder"`, `"security-reviewer"`, `"grok-advisor"`).
    name: String,
    /// ACP harness profile ID from `list_profiles` (e.g. `"agy"`, `"claude"`, `"codex"`, `"grok"`, `"gemini"`, `"opencode"`, `"goose"`).
    profile: String,
    /// Use `builder` to implement changes, `reviewer` to inspect them, `advisor` for advice, or `custom` for another assignment. All roles use the same harness permissions.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "super::RolePresetDto")]
    role: RolePreset,
    /// Absolute repository root, required when creating a workspace. With workspace_path, supply the parent repository to recognize a linked worktree for merge (defaults to workspace_path itself). Omit with worktree_of.
    repo_root: Option<PathBuf>,
    /// Pass the builder's agent_id to start a fresh harness in its working directory. Reviewers need either worktree_of or workspace_path. Omit repo_root, workspace_mode and workspace_path when using worktree_of.
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<String>")]
    worktree_of: Option<AgentId>,
    /// Run in this existing absolute directory outside the acpee state directory. Cleanup preserves the directory and its branch. Only one live builder can use a path. Omit worktree_of and workspace_mode.
    #[serde(default)]
    workspace_path: Option<PathBuf>,
    /// Seed a new acpee-created git_worktree with matching Git-ignored files from repo_root before the harness starts. Files use copy-on-write by default. Use gitignore-style patterns, e.g. `["target/", "!target/**/incremental/"]`. Omit to read `.worktreeinclude` from repo_root if present. Pass `[]` to disable seeding.
    copy_ignored: Option<Vec<String>>,
    /// git_worktree creates a separate branch (builder default). shared runs in repo_root (advisor and custom default). temp_clone creates a disposable clone that cannot be merged with merge_worktree. Omit with workspace_path or worktree_of.
    #[serde(default)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<super::WorkspaceModeDto>")]
    workspace_mode: Option<WorkspaceMode>,
    /// Optional cohort identifier (e.g. `"grp_sprint1"`) shared across parallel workers so `await_events` can monitor the entire fan-out batch with one call.
    #[serde(default)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<String>")]
    group_id: Option<GroupId>,
    /// Optional model value from `list_profiles(profile)`. Omit to use the harness default.
    #[serde(default)]
    model: Option<String>,
    /// Optional reasoning-effort value such as `"xhigh"`. Use `list_profiles(profile, model)` to see which values that model supports. Unsupported selections fail this worker's spawn.
    #[serde(default, alias = "reasoning_effort")]
    effort: Option<String>,
    /// Optional role/persona instructions injected into `session/new` when supported by the target ACP harness.
    #[serde(default)]
    system_prompt: Option<String>,
}
json_model!(SpawnAgentRequest, SpawnAgentRequestDto, deserialize);

/// Prompt assignment dispatched to an existing spawned worker via `dispatch_prompts`.
#[serde_as]
#[derive(Deserialize, JsonSchema)]
#[serde(remote = "DispatchPromptItem")]
#[schemars(rename = "DispatchPromptItem")]
pub(crate) struct DispatchPromptItemDto {
    /// Optional durable work item for this turn. Multiple workers can contribute to one open item after its dependencies are done.
    #[serde(default)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<String>")]
    work_item_id: Option<WorkItemId>,
    /// Target `agent_id` returned by `spawn_agents`. The worker must currently be in `"idle"` status.
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "String")]
    agent_id: AgentId,
    /// Concrete task instructions, review rubric, or refactor audit prompt for the worker. Remind Reviewers and Advisors to call `submit_structured_output` before finishing.
    prompt: String,
}
json_model!(DispatchPromptItem, DispatchPromptItemDto, deserialize);

/// Controls whether `dispatch_prompts` returns task handles immediately or blocks for single-agent turns.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "DispatchWaitMode")]
#[schemars(rename = "DispatchWaitMode")]
#[serde(rename_all = "snake_case")]
pub(crate) enum DispatchWaitModeDto {
    /// Non-blocking (default): starts all prompt turns in the background and returns `task_id` handles immediately. Use `"async"` when fanning out across multiple Builders or Advisors, then monitor with `await_events`.
    Async,
    /// Blocking convenience mode: waits up to 300s until all dispatched agents finish their turn OR at least one pauses on a `pending_interrupt` (`permission_request` or `worker_question`). Ideal for sequential 1-on-1 Builder => Reviewer loops.
    UntilInterruptOrDone,
}
json_model!(
    DispatchWaitMode,
    DispatchWaitModeDto,
    serialize,
    deserialize
);

/// Wakeup policy controlling when `await_events` returns to the Coordinator.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "WakeCondition")]
#[schemars(rename = "WakeCondition")]
#[serde(rename_all = "snake_case")]
pub(crate) enum WakeConditionDto {
    /// Recommended for fan-out loops: blocks until EITHER any watched agent emits a `pending_interrupt` (needing `resolve_interrupt`) OR every watched agent has finished its active turn (`idle` / `terminated` / `failed`).
    InterruptOrAllDone,
    /// Rolling pools: wake for a pending interrupt, any watched task settling, or a watched worker exiting.
    InterruptOrAnyDone,
    /// Default. Wait for the next watched worker state transition.
    AnyEvent,
    /// Also watch coalesced transcript and plan updates.
    AnyActivity,
}
json_model!(WakeCondition, WakeConditionDto, serialize, deserialize);

/// Mid-session lifecycle or configuration control action executed by `steer_or_cancel`.
#[serde_as]
#[derive(Deserialize, JsonSchema)]
#[serde(remote = "SteerOperation")]
#[schemars(rename = "SteerOperation")]
#[serde(rename_all = "snake_case")]
pub(crate) enum SteerOperationDto {
    /// Cooperatively cancels the worker's in-flight prompt turn (`session/cancel`) and cancels any pending permission requests, returning the worker to `idle` so it can accept a new prompt.
    CancelTurn,
    /// Switches the worker's ACP operating mode via `session/set_mode` (requires `value`, e.g. `"plan"`, `"code"`, `"ask"`).
    SetMode,
    /// Switches the worker's active model mid-session via `session/set_config_option(configId="model")` (requires `value`, e.g. `"gpt-5.4"`).
    SwitchModel,
    /// Terminates the worker's ACP session and reaps its entire OS process group (`SIGTERM` -> `SIGKILL`), leaving any unmerged git worktree intact on disk until `merge_worktree`.
    KillAgent,
}
json_model!(SteerOperation, SteerOperationDto, deserialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "SpawnedAgentSummary")]
pub(crate) struct SpawnedAgentSummaryDto {
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    name: String,
    profile: String,
    #[serde_as(as = "JsonModel")]
    role: RolePreset,
    #[serde_as(as = "JsonModel")]
    workspace_mode: WorkspaceMode,
    cwd: PathBuf,
    worktree_branch: Option<String>,
    acp_session_id: String,
    #[serde_as(as = "JsonModel")]
    seed: SeedReport,
}
json_model!(SpawnedAgentSummary, SpawnedAgentSummaryDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "SpawnResult")]
#[serde(untagged)]
pub(crate) enum SpawnResultDto {
    Spawned(#[serde_as(as = "JsonModel")] SpawnedAgentSummary),
    Failed {
        name: String,
        profile: String,
        error: String,
        #[serde_as(as = "JsonModel")]
        seed: SeedReport,
    },
}
json_model!(SpawnResult, SpawnResultDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "DispatchedTaskSummary")]
pub(crate) struct DispatchedTaskSummaryDto {
    wait_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<JsonModel>")]
    work_item_id: Option<WorkItemId>,
    #[serde_as(as = "JsonModel")]
    task_id: TaskId,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    #[serde_as(as = "JsonModel")]
    status: TaskLifecycleStatus,
    #[serde_as(as = "Option<JsonModel>")]
    outcome: Option<TurnOutcome>,
    #[serde_as(as = "Option<JsonModel>")]
    pending_interrupt: Option<InterruptRecord>,
}
json_model!(DispatchedTaskSummary, DispatchedTaskSummaryDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "AgentCard")]
pub(crate) struct AgentCardDto {
    #[serde(flatten)]
    #[serde_as(as = "JsonModel")]
    agent: AgentRecord,
    #[serde(flatten)]
    #[serde_as(as = "JsonModel")]
    activity: ActivityPreview,
    #[serde_as(as = "Option<JsonModel>")]
    pending_interrupt: Option<InterruptRecord>,
}
json_model!(AgentCard, AgentCardDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "AwaitEventsSnapshot")]
pub(crate) struct AwaitEventsSnapshotDto {
    timed_out: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    has_more: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    resync_required: bool,
    seq: u64,
    #[serde_as(as = "Vec<JsonModel>")]
    agents: Vec<AgentCard>,
    #[serde_as(as = "Vec<JsonModel>")]
    tasks: Vec<TaskSummary>,
    #[serde_as(as = "Vec<JsonModel>")]
    pending_interrupts: Vec<InterruptRecord>,
}
json_model!(AwaitEventsSnapshot, AwaitEventsSnapshotDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "ActivityPreview")]
pub(crate) struct ActivityPreviewDto {
    last_thought: Option<String>,
    last_assistant_line: Option<String>,
    current_tool_title: Option<String>,
    plan_summary: Option<String>,
}
json_model!(ActivityPreview, ActivityPreviewDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "AgentInspection")]
pub(crate) struct AgentInspectionDto {
    #[serde_as(as = "JsonModel")]
    activity: ActivityPreview,
    #[serde_as(as = "Option<JsonModel>")]
    pending_interrupt: Option<InterruptRecord>,
    #[serde_as(as = "JsonModel")]
    agent: AgentRecord,
    files_changed: Option<Vec<String>>,
    plan: Option<String>,
    #[serde_as(as = "Option<JsonModel>")]
    latest_report: Option<StructuredReport>,
    stderr_tail: String,
    #[serde_as(as = "Vec<JsonModel>")]
    transcript_tail: Vec<TranscriptEntry>,
    #[serde_as(as = "Vec<JsonModel>")]
    tasks: Vec<TaskRecord>,
}
json_model!(AgentInspection, AgentInspectionDto, serialize);

#[derive(Serialize)]
#[serde(remote = "SeedReport", untagged)]
enum SeedReportDto {
    Copied {
        files: u64,
        bytes: u64,
        reflinked: u64,
        millis: u64,
    },
    Skipped {
        skipped: String,
    },
    Error {
        error: String,
    },
}
json_model!(SeedReport, SeedReportDto, serialize);
