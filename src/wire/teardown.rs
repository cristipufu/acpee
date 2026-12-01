use super::JsonModel;
use crate::app::teardown::{Entry, Report, Totals};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::{collections::BTreeSet, path::PathBuf};
#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "Report")]
struct ReportDto {
    #[serde_as(as = "Vec<JsonModel>")]
    agents: Vec<Entry>,
    #[serde_as(as = "Vec<JsonModel>")]
    orphans: Vec<Entry>,
    #[serde_as(as = "JsonModel")]
    totals: Totals,
    kept_branches: BTreeSet<String>,
    pub daemon_stopped: bool,
    draining: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}
#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "Totals")]
struct TotalsDto {
    agents: usize,
    with_uncommitted: usize,
    with_unmerged: usize,
}
#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "Entry")]
struct EntryDto {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    profile_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    workspace_mode: String,
    repo_root: Option<PathBuf>,
    cwd: PathBuf,
    worktree_branch: Option<String>,
    uncommitted_files: Option<usize>,
    unmerged_commits: Option<u64>,
    removes: String,
    deletes_branch: bool,
    would_back_up: bool,
    backup_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    removed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    branch_deleted: Option<bool>,
    error: Option<String>,
}
json_model!(Report, ReportDto, serialize, deserialize);
json_model!(Totals, TotalsDto, serialize, deserialize);
json_model!(Entry, EntryDto, serialize, deserialize);
