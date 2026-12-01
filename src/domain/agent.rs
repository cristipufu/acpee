use crate::error::DomainError;
use crate::ids::{AgentId, GroupId};
use crate::ring_buffer::ByteSized;
use std::path::PathBuf;

/// Role preset governing default permission boundaries and default workspace isolation for a spawned ACP worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RolePreset {
    /// Code-writing worker. Defaults to `git_worktree` isolation; auto-allows file reads/edits inside its worktree and escalates shell commands to the coordinator and outside-worktree paths to a human.
    Builder,
    /// Separate harness attached to its builder’s working directory. Rejects reported writes and shell execution.
    Reviewer,
    /// Read-only architecture/refactor/security advisor. Defaults to `shared` workspace; Tier-1 policy strictly blocks any workspace mutations so multiple advisors can run concurrently with zero disk overhead.
    Advisor,
    /// Custom worker where non-trivial permission requests are escalated to the Coordinator.
    Custom,
}

impl RolePreset {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Builder => "builder",
            Self::Reviewer => "reviewer",
            Self::Advisor => "advisor",
            Self::Custom => "custom",
        }
    }
}

/// Filesystem isolation strategy used when provisioning a worker's working directory (`cwd`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceMode {
    /// Uses an existing working directory. Attached sessions share the builder’s files.
    Shared,
    /// Creates an isolated `git worktree` on branch `acpee/<agent_id>`. Best for `builder` agents (especially parallel fan-out) so changes stay isolated until `merge_worktree`.
    GitWorktree,
    /// Creates a standalone `git clone --no-hardlinks --dissociate` directory for throwaway experiments that will not be merged via git worktree branches.
    TempClone,
}

impl WorkspaceMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::GitWorktree => "git_worktree",
            Self::TempClone => "temp_clone",
        }
    }
}

/// Explicit finite state machine for an ACP worker session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentStatus {
    /// Subprocess is launching and completing ACP `initialize` + `session/new`.
    Spawning,
    /// Session is ready to accept a new prompt via `dispatch_prompts`.
    Idle,
    /// Worker is actively executing a prompt turn.
    RunningTurn,
    /// Worker is paused mid-turn waiting for `resolve_interrupt` (permission approval or `ask_coordinator` answer).
    AwaitingInterrupt,
    /// Worker session was cleanly shut down via `steer_or_cancel` or `merge_worktree`.
    Terminated,
    /// Worker subprocess exited unexpectedly or failed handshake.
    Failed,
}

impl AgentStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Spawning => "spawning",
            Self::Idle => "idle",
            Self::RunningTurn => "running_turn",
            Self::AwaitingInterrupt => "awaiting_interrupt",
            Self::Terminated => "terminated",
            Self::Failed => "failed",
        }
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Terminated | Self::Failed)
    }

    pub fn transition_to(self, next: Self) -> Result<Self, DomainError> {
        let valid = match (self, next) {
            (Self::Spawning, Self::Idle | Self::Failed | Self::Terminated)
            | (Self::Idle, Self::RunningTurn | Self::Terminated | Self::Failed)
            | (
                Self::RunningTurn,
                Self::Idle | Self::AwaitingInterrupt | Self::Terminated | Self::Failed,
            )
            | (
                Self::AwaitingInterrupt,
                Self::RunningTurn | Self::Idle | Self::Terminated | Self::Failed,
            ) => true,
            (curr, target) if curr == target => true,
            _ => false,
        };
        if valid {
            Ok(next)
        } else {
            Err(DomainError::InvalidStateTransition {
                entity: "agent",
                from: self.as_str(),
                to: next.as_str(),
            })
        }
    }
}

/// Durable identity of a worker process group or Windows process tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerProcess {
    pub pid: u32,
    pub birth: String,
}

/// Persistent metadata describing a managed ACP worker session.
#[derive(Debug, Clone)]
pub struct AgentInfo {
    pub id: AgentId,
    pub name: String,
    pub profile_id: String,
    pub role: RolePreset,
    pub group_id: Option<GroupId>,
    pub worktree_of: Option<AgentId>,
    pub workspace_mode: WorkspaceMode,
    pub repo_root: PathBuf,
    pub cwd: PathBuf,
    pub worktree_branch: Option<String>,
    pub acp_session_id: Option<String>,
    pub created_at_epoch_ms: i64,
}

#[derive(Debug, Clone)]
pub struct AgentRecord {
    pub info: AgentInfo,
    status: AgentStatus,
}

impl AgentRecord {
    pub fn from_state(info: AgentInfo, status: AgentStatus) -> Self {
        Self { info, status }
    }
    pub fn status(&self) -> AgentStatus {
        self.status
    }

    pub fn transition_to(&mut self, next: AgentStatus) -> Result<(), DomainError> {
        self.status = self.status.transition_to(next)?;
        Ok(())
    }
}

/// Streamed transcript item stored in each worker's bounded ring buffer.
#[derive(Debug, Clone)]
pub struct TranscriptEntry {
    pub kind: TranscriptKind,
    pub text: String,
    pub timestamp_epoch_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TranscriptKind {
    Prompt,
    AssistantMessage,
    Thought,
    ToolCall,
    SystemNotice,
    Stderr,
}

impl ByteSized for TranscriptEntry {
    fn byte_footprint(&self) -> usize {
        self.text.len().saturating_add(32)
    }
}

/// Structured report submitted by a Reviewer or Refactor Advisor via `submit_structured_output`.
#[derive(Debug, Clone)]
pub struct StructuredReport {
    /// Review decision (`approved`, `changes_requested`, or `comment_only`). Set for code reviews; omit or set `comment_only` for open-ended advisory audits.
    pub verdict: Option<ReviewVerdict>,
    /// Concise executive summary of what was reviewed, built, or discovered.
    pub summary: String,
    /// Actionable file/line-scoped findings, bugs, or refactoring recommendations.
    pub findings: Vec<StructuredFinding>,
    /// Opaque report metadata in the format supplied by the worker.
    pub metadata: Option<Box<str>>,
}

/// Overall code review decision returned by a `reviewer` worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewVerdict {
    /// Changes meet quality, correctness, and test requirements and are ready to merge.
    Approved,
    /// Blocking defects or missing tests must be addressed by the builder before merging.
    ChangesRequested,
    /// Non-blocking observations or advisory synthesis.
    CommentOnly,
}

/// Individual issue, risk, or refactoring opportunity identified by a Reviewer or Advisor.
#[derive(Debug, Clone)]
pub struct StructuredFinding {
    /// Impact severity (`critical`, `high`, `medium`, `low`, or `info`).
    pub severity: FindingSeverity,
    /// Short one-line title of the finding.
    pub title: String,
    /// Relative repository file path where the finding applies, if applicable (e.g. `"src/auth/token.rs"`).
    pub file: Option<String>,
    /// 1-based line number in `file`, if applicable.
    pub line: Option<u32>,
    /// Concrete explanation and recommended fix.
    pub details: String,
}

/// Severity level for a `StructuredFinding`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FindingSeverity {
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
