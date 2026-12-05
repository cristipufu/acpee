use super::JsonModel;
use crate::domain::{
    agent::{ReviewVerdict, RolePreset},
    ids::{AgentId, TaskId, WorkItemId},
    interrupt::InterruptRecord,
    task::TaskRecord,
    work_item::{WorkItemState, WorkItemSummary},
};
use crate::ports::{
    work_items::*,
    workspace::{MergeStrategy, WorkspaceMergeOutcome},
};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::path::PathBuf;

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(remote = "WorkItemState", rename_all = "snake_case")]
#[schemars(rename = "WorkItemState")]
pub(crate) enum WorkItemStateDto {
    Open,
    Done,
    Cancelled,
}
json_model!(WorkItemState, WorkItemStateDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "MergeStatus", tag = "status", rename_all = "snake_case")]
enum MergeStatusDto {
    Pending,
    Succeeded {
        #[serde_as(as = "JsonModel")]
        outcome: WorkspaceMergeOutcome,
    },
    Failed {
        error: String,
    },
    Interrupted {
        error: String,
    },
}
json_model!(MergeStatus, MergeStatusDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "WorkItemSummary")]
struct WorkItemSummaryDto {
    #[serde_as(as = "JsonModel")]
    work_item_id: WorkItemId,
    title: String,
    #[serde_as(as = "JsonModel")]
    state: WorkItemState,
    #[serde_as(as = "Vec<JsonModel>")]
    depends_on: Vec<WorkItemId>,
    #[serde_as(as = "Vec<JsonModel>")]
    unmet_dependencies: Vec<WorkItemId>,
    #[serde_as(as = "Vec<JsonModel>")]
    active_agent_ids: Vec<AgentId>,
    merge_in_progress: bool,
}
json_model!(WorkItemSummary, WorkItemSummaryDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "WorkItemTurn")]
struct WorkItemTurnDto {
    name: String,
    #[serde_as(as = "JsonModel")]
    role: RolePreset,
    cwd: PathBuf,
    worktree_branch: Option<String>,
    #[serde_as(as = "JsonModel")]
    task: TaskRecord,
}
json_model!(WorkItemTurn, WorkItemTurnDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "WorkItemMerge")]
struct WorkItemMergeDto {
    #[serde_as(as = "JsonModel")]
    task_id: TaskId,
    created_at: String,
    updated_at: String,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    #[serde_as(as = "JsonModel")]
    strategy: MergeStrategy,
    #[serde(flatten, with = "MergeStatusDto")]
    status: MergeStatus,
}
json_model!(WorkItemMerge, WorkItemMergeDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "WorkItemDetail")]
struct WorkItemDetailDto {
    #[serde(flatten)]
    #[serde_as(as = "JsonModel")]
    item: WorkItemSummary,
    description: String,
    resolution: Option<String>,
    #[serde_as(as = "Vec<JsonModel>")]
    turns: Vec<TurnPreview>,
    #[serde_as(as = "Option<JsonModel>")]
    next_turns_before: Option<TaskId>,
    #[serde_as(as = "Option<JsonModel>")]
    next_merges_before: Option<TaskId>,
    #[serde_as(as = "Vec<JsonModel>")]
    pending_interrupts: Vec<InterruptRecord>,
    #[serde_as(as = "Vec<JsonModel>")]
    merges: Vec<WorkItemMerge>,
}
json_model!(WorkItemDetail, WorkItemDetailDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "TurnPreview")]
struct TurnPreviewDto {
    #[serde_as(as = "JsonModel")]
    task_id: TaskId,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    name: String,
    #[serde_as(as = "JsonModel")]
    role: RolePreset,
    #[serde_as(as = "JsonModel")]
    status: crate::domain::task::TaskLifecycleStatus,
    #[serde_as(as = "Option<JsonModel>")]
    verdict: Option<ReviewVerdict>,
    summary: String,
}
json_model!(TurnPreview, TurnPreviewDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "WorkItemPage")]
struct WorkItemPageDto {
    #[serde_as(as = "Vec<JsonModel>")]
    items: Vec<WorkItemSummary>,
    #[serde_as(as = "Option<JsonModel>")]
    next_before: Option<WorkItemId>,
}
json_model!(WorkItemPage, WorkItemPageDto, serialize);
