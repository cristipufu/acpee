use super::JsonModel;
use crate::domain::{agent::*, ids::*, task::*};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "TaskLifecycleStatus")]
#[serde(rename_all = "snake_case")]
pub(crate) enum TaskLifecycleStatusDto {
    Working,
    InputRequired,
    Completed,
    Failed,
    Cancelled,
}
json_model!(
    TaskLifecycleStatus,
    TaskLifecycleStatusDto,
    serialize,
    deserialize
);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "TurnOutcome")]
pub(crate) struct TurnOutcomeDto {
    stop_reason: String,
    assistant_text: String,
    #[serde_as(as = "Option<JsonModel>")]
    structured_report: Option<StructuredReport>,
}
json_model!(TurnOutcome, TurnOutcomeDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "TaskRecord")]
pub(crate) struct TaskRecordDto {
    #[serde_as(as = "JsonModel")]
    id: TaskId,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    #[serde_as(as = "JsonModel")]
    status: TaskLifecycleStatus,
    prompt: String,
    #[serde_as(as = "Option<JsonModel>")]
    outcome: Option<TurnOutcome>,
    error_message: Option<String>,
    created_at_epoch_ms: i64,
    updated_at_epoch_ms: i64,
}
json_model!(TaskRecord, TaskRecordDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "TaskSummary")]
pub(crate) struct TaskSummaryDto {
    #[serde_as(as = "JsonModel")]
    id: TaskId,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    #[serde_as(as = "JsonModel")]
    status: TaskLifecycleStatus,
    prompt_preview: String,
    #[serde_as(as = "Option<JsonModel>")]
    outcome: Option<TurnOutcome>,
    error_message: Option<String>,
    created_at_epoch_ms: i64,
    updated_at_epoch_ms: i64,
}
json_model!(TaskSummary, TaskSummaryDto, serialize, deserialize);
