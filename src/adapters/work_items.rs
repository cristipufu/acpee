use crate::domain::{
    ids::WorkItemId,
    work_item::{WorkItemChanges, WorkItemState},
};
use crate::wire::JsonModel;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

#[derive(Debug, clap::Args, Deserialize, Serialize, JsonSchema)]
pub struct CreateWorkItem {
    /// Short description of the outcome the coordinator wants.
    pub title: String,
    /// Optional context and acceptance criteria for this work.
    #[arg(long, default_value = "")]
    #[serde(default)]
    pub description: String,
    /// IDs of work items that must be done before dispatch or merge. Defaults to empty.
    #[arg(long,num_args=1..)]
    #[serde(default)]
    pub depends_on: Vec<String>,
}

#[derive(Debug, clap::Args, Deserialize, Serialize, JsonSchema)]
pub struct GetWorkItem {
    /// Durable ID returned by create_work_item, shared by every linked turn.
    pub work_item_id: String,
    /// To read older turn summaries, pass next_turns_before from this item.
    #[arg(long)]
    pub turns_before: Option<String>,
    /// To read older Git attempts, pass next_merges_before from this item.
    #[arg(long)]
    pub merges_before: Option<String>,
}

#[derive(Debug, clap::Args, Deserialize, Serialize, JsonSchema)]
pub struct GetWorkItemTurn {
    /// Durable work item that owns the turn.
    pub work_item_id: String,
    /// ID of the exact turn whose complete prompt, outcome and findings are needed.
    pub task_id: String,
}

#[serde_as]
#[derive(Debug, clap::Args, Deserialize, Serialize, JsonSchema)]
pub struct ListWorkItems {
    /// Select open, done or cancelled items. Defaults to open.
    #[arg(long)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<crate::wire::WorkItemStateDto>")]
    pub state: Option<WorkItemState>,
    /// Show open items with all dependencies done and no active turn or merge.
    #[arg(long)]
    #[serde(default)]
    pub ready_only: bool,
    /// Continue with next_before from the previous page, using the same filters.
    #[arg(long)]
    pub before: Option<String>,
}

#[serde_as]
#[derive(Debug, clap::Args, Deserialize, Serialize, JsonSchema)]
pub struct UpdateWorkItem {
    /// Durable ID of the work item to edit or close.
    pub work_item_id: String,
    /// Replace the title. Omit to keep the current title.
    #[arg(long)]
    pub title: Option<String>,
    /// Replace the description or acceptance criteria.
    #[arg(long)]
    pub description: Option<String>,
    /// Replace all dependencies. An empty array clears them.
    #[arg(long,num_args=0..)]
    pub depends_on: Option<Vec<String>>,
    /// Close as done or cancelled after linked operations settle. Omit to edit an open item.
    #[arg(long)]
    #[serde_as(as = "Option<JsonModel>")]
    #[schemars(with = "Option<crate::wire::WorkItemStateDto>")]
    pub state: Option<WorkItemState>,
    /// Record the coordinator's decision or final outcome.
    #[arg(long)]
    pub resolution: Option<String>,
}
pub(super) fn ids(values: Vec<String>) -> Vec<WorkItemId> {
    values.into_iter().map(WorkItemId::from_raw).collect()
}
impl From<UpdateWorkItem> for WorkItemChanges {
    fn from(p: UpdateWorkItem) -> Self {
        Self {
            title: p.title,
            description: p.description,
            depends_on: p.depends_on.map(ids),
            state: p.state,
            resolution: p.resolution,
        }
    }
}

#[derive(Debug, clap::Subcommand)]
pub enum BoardCommand {
    /// Create an open work item.
    Create(CreateWorkItem),
    /// List items, optionally filtering to ready work.
    List(ListWorkItems),
    /// Read the item, linked turns, pending interrupts and merge history.
    Get(GetWorkItem),
    /// Retrieve a single complete turn, including its workspace and review findings.
    Turn(GetWorkItemTurn),
    /// Edit dependencies or close an item.
    Update(UpdateWorkItem),
}

impl BoardCommand {
    pub(super) fn tool_call(&self) -> Result<(&'static str, serde_json::Value), serde_json::Error> {
        match self {
            Self::Create(p) => Ok(("create_work_item", serde_json::to_value(p)?)),
            Self::List(p) => Ok(("list_work_items", serde_json::to_value(p)?)),
            Self::Get(p) => Ok(("get_work_item", serde_json::to_value(p)?)),
            Self::Turn(p) => Ok(("get_work_item_turn", serde_json::to_value(p)?)),
            Self::Update(p) => Ok(("update_work_item", serde_json::to_value(p)?)),
        }
    }
}
