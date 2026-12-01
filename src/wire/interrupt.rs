use super::JsonModel;
use crate::domain::{ids::*, interrupt::*};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::path::PathBuf;
#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "PermissionChoice")]
pub(crate) struct PermissionChoiceDto {
    option_id: String,
    label: String,
    #[serde_as(as = "JsonModel")]
    kind: PermissionChoiceKind,
}
json_model!(
    PermissionChoice,
    PermissionChoiceDto,
    serialize,
    deserialize
);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "PermissionChoiceKind")]
#[serde(rename_all = "snake_case")]
pub(crate) enum PermissionChoiceKindDto {
    AllowOnce,
    AllowAlways,
    RejectOnce,
    RejectAlways,
}
json_model!(
    PermissionChoiceKind,
    PermissionChoiceKindDto,
    serialize,
    deserialize
);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "InterruptKind")]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum InterruptKindDto {
    PermissionRequest {
        tool_kind: String,
        title: String,
        target_path: Option<PathBuf>,
        #[serde(default)]
        additional_paths: Vec<PathBuf>,
        command_line: Option<String>,
        escalation_reason: String,
        requires_human_elicitation: bool,
        #[serde_as(as = "Vec<JsonModel>")]
        options: Vec<PermissionChoice>,
    },

    WorkerQuestion {
        question: String,
        #[serde(default)]
        choices: Vec<String>,
        context: Option<String>,
    },
}
json_model!(InterruptKind, InterruptKindDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "InterruptResolution")]
#[serde(tag = "action", rename_all = "snake_case")]
pub(crate) enum InterruptResolutionDto {
    AllowOnce,
    AllowSession,
    Reject { reason: Option<String> },
    Answer { text: String },
    EscalateToHuman { reason: Option<String> },
}
json_model!(
    InterruptResolution,
    InterruptResolutionDto,
    serialize,
    deserialize
);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "InterruptStatus")]
#[serde(rename_all = "snake_case")]
pub(crate) enum InterruptStatusDto {
    Pending,
    Resolved,
    Cancelled,
}
json_model!(InterruptStatus, InterruptStatusDto, serialize, deserialize);

#[serde_as]
#[derive(Serialize, Deserialize)]
#[serde(remote = "InterruptRecord")]
pub(crate) struct InterruptRecordDto {
    #[serde_as(as = "JsonModel")]
    id: InterruptId,
    #[serde_as(as = "JsonModel")]
    agent_id: AgentId,
    #[serde_as(as = "JsonModel")]
    kind: InterruptKind,
    #[serde_as(as = "JsonModel")]
    status: InterruptStatus,
    #[serde_as(as = "Option<JsonModel>")]
    resolution: Option<InterruptResolution>,
    created_at_epoch_ms: i64,
}
json_model!(InterruptRecord, InterruptRecordDto, serialize, deserialize);
