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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    settled_seq: Option<u64>,
    #[serde_as(as = "JsonModel")]
    id: TaskId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<JsonModel>")]
    work_item_id: Option<WorkItemId>,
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
#[derive(Serialize)]
#[serde(remote = "TaskSummary")]
pub(crate) struct TaskSummaryDto {
    #[serde_as(as = "JsonModel")]
    id: TaskId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<JsonModel>")]
    work_item_id: Option<WorkItemId>,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    #[serde_as(as = "JsonModel")]
    status: TaskLifecycleStatus,
    #[serde(flatten, with = "TaskDetailDto")]
    detail: TaskDetail,
}
json_model!(TaskSummary, TaskSummaryDto, serialize);

#[serde_as]
#[derive(Serialize)]
#[serde(remote = "TaskDetail", untagged)]
enum TaskDetailDto {
    Brief {
        summary: String,
        #[serde_as(as = "Option<JsonModel>")]
        #[serde(skip_serializing_if = "Option::is_none")]
        verdict: Option<ReviewVerdict>,
    },
    Historical {
        outcome_chars: usize,
    },
    Full {
        prompt_preview: String,
        #[serde_as(as = "Option<JsonModel>")]
        outcome: Option<TurnOutcome>,
        error_message: Option<String>,
        created_at_epoch_ms: i64,
        updated_at_epoch_ms: i64,
    },
}

// Decode the SQLite projection directly from JSON so structured report metadata
// can retain its original JSON representation, including inside a full outcome.
#[serde_as]
#[derive(Deserialize)]
struct StoredTaskSummary {
    #[serde_as(as = "JsonModel")]
    id: TaskId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<JsonModel>")]
    work_item_id: Option<WorkItemId>,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    #[serde_as(as = "JsonModel")]
    status: TaskLifecycleStatus,
    summary: Option<String>,
    #[serde_as(as = "Option<JsonModel>")]
    verdict: Option<ReviewVerdict>,
    outcome_chars: Option<usize>,
    prompt_preview: Option<String>,
    #[serde_as(as = "Option<JsonModel>")]
    outcome: Option<TurnOutcome>,
    error_message: Option<String>,
    created_at_epoch_ms: Option<i64>,
    updated_at_epoch_ms: Option<i64>,
}

impl<'de> serde_with::DeserializeAs<'de, TaskSummary> for JsonModel {
    fn deserialize_as<D: serde::Deserializer<'de>>(d: D) -> Result<TaskSummary, D::Error> {
        use serde::de::Error;
        let row = StoredTaskSummary::deserialize(d)?;
        let detail = match (row.summary, row.outcome_chars) {
            (Some(summary), _) => TaskDetail::Brief {
                summary,
                verdict: row.verdict,
            },
            (None, Some(outcome_chars)) => TaskDetail::Historical { outcome_chars },
            (None, None) => TaskDetail::Full {
                prompt_preview: row
                    .prompt_preview
                    .ok_or_else(|| D::Error::missing_field("prompt_preview"))?,
                outcome: row.outcome,
                error_message: row.error_message,
                created_at_epoch_ms: row
                    .created_at_epoch_ms
                    .ok_or_else(|| D::Error::missing_field("created_at_epoch_ms"))?,
                updated_at_epoch_ms: row
                    .updated_at_epoch_ms
                    .ok_or_else(|| D::Error::missing_field("updated_at_epoch_ms"))?,
            },
        };
        Ok(TaskSummary {
            id: row.id,
            work_item_id: row.work_item_id,
            agent_id: row.agent_id,
            status: row.status,
            detail,
        })
    }
}
