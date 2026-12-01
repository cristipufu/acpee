use super::JsonModel;
use crate::ports::{profiles::*, workspace::*};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::collections::BTreeMap;
use std::path::PathBuf;
/// Strategy used by `merge_worktree` to integrate or discard a `git_worktree` builder's changes.
#[serde_as]
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(remote = "MergeStrategy")]
#[schemars(rename = "MergeStrategy")]
#[serde(rename_all = "snake_case")]
pub(crate) enum MergeStrategyDto {
    /// Auto-snapshots any uncommitted worktree edits onto `acpee/<agent_id>` and merges into `repo_root`'s current branch with `git merge --no-ff`. Aborts cleanly and preserves the worktree if conflicts occur.
    MergeNoFf,
    /// Auto-snapshots uncommitted worktree edits and cherry-picks the commit onto `repo_root`'s current branch. Aborts cleanly on conflict.
    CherryPick,
    /// Drops the builder's unmerged changes without touching `repo_root` (removes the worktree and temporary branch when `cleanup: true`).
    Discard,
}
json_model!(MergeStrategy, MergeStrategyDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "WorkspaceMergeOutcome")]
pub(crate) struct WorkspaceMergeOutcomeDto {
    #[serde_as(as = "JsonModel")]
    strategy: MergeStrategy,
    committed_worktree_changes: bool,
    summary: String,
    cleaned_up: bool,
    removes: &'static str,
}
json_model!(WorkspaceMergeOutcome, WorkspaceMergeOutcomeDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "HarnessProfile")]
pub(crate) struct HarnessProfileDto {
    id: String,
    display_name: String,
    command: String,
    args: Vec<String>,
    default_config_options: BTreeMap<String, String>,

    client_fs_enabled: bool,
    client_terminal_enabled: bool,
}
json_model!(HarnessProfile, HarnessProfileDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "ProfileHealth")]
pub(crate) struct ProfileHealthDto {
    #[serde_as(as = "JsonModel")]
    profile: HarnessProfile,
    available: bool,
    resolved_binary: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resolved_cli: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unavailable_reason: Option<String>,
    #[serde_as(as = "Option<JsonModel>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    options: Option<ProfileOptions>,
}
json_model!(ProfileHealth, ProfileHealthDto, serialize);

#[derive(Serialize)]
#[serde(remote = "ProfileChoice")]
struct ProfileChoiceDto {
    value: String,
    name: String,
}
json_model!(ProfileChoice, ProfileChoiceDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "ProfileSelector")]
struct ProfileSelectorDto {
    current: String,
    #[serde_as(as = "Vec<JsonModel>")]
    choices: Vec<ProfileChoice>,
}
json_model!(ProfileSelector, ProfileSelectorDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "ProfileOptions")]
struct ProfileOptionsDto {
    #[serde_as(as = "Option<JsonModel>")]
    model: Option<ProfileSelector>,
    #[serde_as(as = "Option<JsonModel>")]
    effort: Option<ProfileSelector>,
}
json_model!(ProfileOptions, ProfileOptionsDto, serialize);
