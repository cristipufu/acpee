use super::JsonModel;
use crate::domain::{agent::*, ids::*};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::path::PathBuf;
/// Role preset governing the assignment and default workspace for a spawned ACP worker.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "RolePreset")]
#[schemars(rename = "RolePreset")]
#[serde(rename_all = "snake_case")]
pub(crate) enum RolePresetDto {
    /// Code-writing worker with an isolated worktree by default.
    Builder,
    /// Fresh harness reviewing files in the selected workspace.
    Reviewer,
    /// Advisor working in the shared repository by default.
    Advisor,
    /// Worker assigned a coordinator-defined task.
    Custom,
}
json_model!(RolePreset, RolePresetDto, serialize, deserialize);

/// Filesystem isolation strategy used when provisioning a worker's working directory (`cwd`).
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "WorkspaceMode")]
#[schemars(rename = "WorkspaceMode")]
#[serde(rename_all = "snake_case")]
pub(crate) enum WorkspaceModeDto {
    /// Uses an existing working directory. Attached sessions share the builder’s files.
    Shared,
    /// Creates an isolated `git worktree` on branch `acpee/<agent_id>`. Best for `builder` agents (especially parallel fan-out) so changes stay isolated until `merge_worktree`.
    GitWorktree,
    /// Creates a standalone `git clone --no-hardlinks --dissociate` directory for throwaway experiments that will not be merged via git worktree branches.
    TempClone,
}
json_model!(WorkspaceMode, WorkspaceModeDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "AgentStatus")]
#[serde(rename_all = "snake_case")]
pub(crate) enum AgentStatusDto {
    Spawning,
    Idle,
    RunningTurn,
    AwaitingInterrupt,
    Terminated,
    Failed,
}
json_model!(AgentStatus, AgentStatusDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "ModelSelection")]
struct ModelSelectionDto {
    model: Option<String>,
    effort: Option<String>,
}
json_model!(ModelSelection, ModelSelectionDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "AgentInfo")]
pub(crate) struct AgentInfoDto {
    #[serde_as(as = "JsonModel")]
    id: AgentId,
    name: String,
    profile_id: String,
    #[serde_as(as = "JsonModel")]
    role: RolePreset,
    #[serde_as(as = "Option<JsonModel>")]
    group_id: Option<GroupId>,
    #[serde_as(as = "Option<JsonModel>")]
    worktree_of: Option<AgentId>,
    #[serde_as(as = "JsonModel")]
    workspace_mode: WorkspaceMode,
    #[serde(default, getter = "encoded_ownership")]
    workspace_owned: Option<bool>,
    #[serde(default)]
    workspace_base: Option<String>,
    repo_root: PathBuf,
    cwd: PathBuf,
    worktree_branch: Option<String>,
    acp_session_id: Option<String>,
    #[serde(flatten)]
    #[serde_as(as = "JsonModel")]
    selection: ModelSelection,
    created_at_epoch_ms: i64,
}
fn encoded_ownership(info: &AgentInfo) -> Option<bool> {
    Some(info.workspace_owned)
}
impl From<AgentInfoDto> for AgentInfo {
    fn from(dto: AgentInfoDto) -> Self {
        Self {
            workspace_owned: dto.workspace_owned.unwrap_or(
                dto.workspace_mode != WorkspaceMode::Shared && dto.worktree_of.is_none(),
            ),
            workspace_base: dto.workspace_base,
            workspace_mode: dto.workspace_mode,
            id: dto.id,
            name: dto.name,
            profile_id: dto.profile_id,
            role: dto.role,
            group_id: dto.group_id,
            worktree_of: dto.worktree_of,
            repo_root: dto.repo_root,
            cwd: dto.cwd,
            worktree_branch: dto.worktree_branch,
            acp_session_id: dto.acp_session_id,
            selection: dto.selection,
            created_at_epoch_ms: dto.created_at_epoch_ms,
        }
    }
}
json_model!(AgentInfo, AgentInfoDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "AgentRecord")]
pub(crate) struct AgentRecordDto {
    #[serde(flatten)]
    #[serde_as(as = "JsonModel")]
    info: AgentInfo,
    #[serde(getter = "AgentRecord::status")]
    #[serde_as(as = "JsonModel")]
    status: AgentStatus,
}
impl From<AgentRecordDto> for AgentRecord {
    fn from(record: AgentRecordDto) -> Self {
        Self::from_state(record.info, record.status)
    }
}
json_model!(AgentRecord, AgentRecordDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "TranscriptEntry")]
pub(crate) struct TranscriptEntryDto {
    #[serde_as(as = "JsonModel")]
    kind: TranscriptKind,
    text: String,
    timestamp_epoch_ms: i64,
}
json_model!(TranscriptEntry, TranscriptEntryDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "TranscriptKind")]
#[serde(rename_all = "snake_case")]
pub(crate) enum TranscriptKindDto {
    Prompt,
    AssistantMessage,
    Thought,
    ToolCall,
    SystemNotice,
}
json_model!(TranscriptKind, TranscriptKindDto, serialize);

/// Structured report submitted by a Reviewer or Refactor Advisor via `submit_structured_output`.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "StructuredReport")]
#[schemars(rename = "StructuredReport", inline)]
pub(crate) struct StructuredReportDto {
    /// Review decision (`approved`, `changes_requested`, or `comment_only`). Set for code reviews; omit or set `comment_only` for open-ended advisory audits.
    #[serde(default)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<super::ReviewVerdictDto>")]
    verdict: Option<ReviewVerdict>,
    /// Concise executive summary of what was reviewed, built, or discovered.
    summary: String,
    /// Actionable file/line-scoped findings, bugs, or refactoring recommendations.
    #[serde(default)]
    #[serde_as(as = "Vec<JsonModel>")]
    #[schemars(with = "Vec<super::StructuredFindingDto>")]
    findings: Vec<StructuredFinding>,
    /// Optional arbitrary JSON metadata (metrics, risk scores, suggested follow-ups).
    #[serde(default)]
    #[serde_as(as = "Option<super::ReportMetadataJson>")]
    #[schemars(with = "Option<serde_json::Value>")]
    metadata: Option<Box<str>>,
}
json_model!(
    StructuredReport,
    StructuredReportDto,
    serialize,
    deserialize
);

/// Individual issue, risk, or refactoring opportunity identified by a Reviewer or Advisor.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "StructuredFinding")]
#[schemars(rename = "StructuredFinding")]
pub(crate) struct StructuredFindingDto {
    /// Impact severity (`critical`, `high`, `medium`, `low`, or `info`).
    #[serde_as(as = "JsonModel")]
    #[schemars(with = "super::FindingSeverityDto")]
    severity: FindingSeverity,
    /// Short one-line title of the finding.
    title: String,
    /// Relative repository file path where the finding applies, if applicable (e.g. `"src/auth/token.rs"`).
    #[serde(default)]
    file: Option<String>,
    /// 1-based line number in `file`, if applicable.
    #[serde(default)]
    line: Option<u32>,
    /// Concrete explanation and recommended fix.
    details: String,
}
json_model!(
    StructuredFinding,
    StructuredFindingDto,
    serialize,
    deserialize
);

/// Overall code review decision returned by a `reviewer` worker.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "ReviewVerdict")]
#[schemars(rename = "ReviewVerdict")]
#[serde(rename_all = "snake_case")]
pub(crate) enum ReviewVerdictDto {
    /// Changes meet quality, correctness, and test requirements and are ready to merge.
    Approved,
    /// Blocking defects or missing tests must be addressed by the builder before merging.
    ChangesRequested,
    /// Non-blocking observations or advisory synthesis.
    CommentOnly,
}
json_model!(ReviewVerdict, ReviewVerdictDto, serialize, deserialize);

/// Severity level for a `StructuredFinding`.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "FindingSeverity")]
#[schemars(rename = "FindingSeverity")]
#[serde(rename_all = "snake_case")]
pub(crate) enum FindingSeverityDto {
    /// Security vulnerability, data loss, crash, or broken build.
    Critical,
    /// Correctness bug, race condition, resource leak, or major regression.
    High,
    /// Architectural smell, edge-case gap, or missing test coverage.
    Medium,
    /// Minor maintainability or clarity improvement.
    Low,
    /// Neutral note or observation.
    Info,
}
json_model!(FindingSeverity, FindingSeverityDto, serialize, deserialize);
