use crate::domain::ids::TaskId;
use crate::ports::work_items::{MergeStatus, WorkItemMerge, WorkItemRepository};
use rmcp::{
    ErrorData,
    model::{
        CallToolResult, ContentBlock, DetailedTask, JsonObject, Task, TaskPayload, TaskStatus,
    },
};

pub(super) fn find(board: &dyn WorkItemRepository, id: &str) -> Result<WorkItemMerge, ErrorData> {
    board
        .get_merge_attempt(&TaskId::from_raw(id))
        .map_err(|error| ErrorData::internal_error(error.to_string(), None))?
        .ok_or_else(|| ErrorData::invalid_params("unknown merge task", None))
}

pub(super) fn metadata(attempt: &WorkItemMerge) -> Task {
    let status = match attempt.status {
        MergeStatus::Pending => TaskStatus::Working,
        MergeStatus::Succeeded { .. } | MergeStatus::Failed { .. } => TaskStatus::Completed,
        MergeStatus::Interrupted { .. } => TaskStatus::Failed,
    };
    Task::new(
        attempt.task_id.as_str(),
        status,
        &attempt.created_at,
        &attempt.updated_at,
    )
    .with_poll_interval_ms(1000)
}

pub(super) fn detail(attempt: &WorkItemMerge) -> Result<DetailedTask, ErrorData> {
    let payload = match &attempt.status {
        MergeStatus::Pending => TaskPayload::Working,
        MergeStatus::Interrupted { error } => TaskPayload::Failed {
            error: object(ErrorData::internal_error(error.clone(), None))?,
        },
        MergeStatus::Failed { error } => TaskPayload::Completed {
            result: object(CallToolResult::error(vec![ContentBlock::text(
                error.clone(),
            )]))?,
        },
        MergeStatus::Succeeded { outcome } => TaskPayload::Completed {
            result: object(super::mcp_coordinator::json_result(outcome)?)?,
        },
    };
    Ok(DetailedTask::new(metadata(attempt), payload))
}

fn object(value: impl serde::Serialize) -> Result<JsonObject, ErrorData> {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::Object(fields)) => Ok(fields),
        _ => Err(ErrorData::internal_error(
            "could not encode merge task result",
            None,
        )),
    }
}
