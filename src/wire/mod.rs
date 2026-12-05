//! JSON representations shared by the HTTP/MCP and SQLite adapters.
use crate::domain::ids::{AgentId, GroupId, InterruptId, TaskId};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_with::{DeserializeAs, SerializeAs, de::DeserializeAsWrap, ser::SerializeAsWrap};
pub(crate) struct JsonModel;

pub(crate) fn encode<T>(value: &T) -> impl Serialize + '_
where
    JsonModel: SerializeAs<T>,
{
    SerializeAsWrap::<T, JsonModel>::new(value)
}
pub(crate) fn decode<T>(json: &str) -> serde_json::Result<T>
where
    JsonModel: for<'de> DeserializeAs<'de, T>,
{
    serde_json::from_str::<DeserializeAsWrap<T, JsonModel>>(json).map(DeserializeAsWrap::into_inner)
}

// Serde's remote derives generate functions on the mirror, not trait implementations.
// Register those functions so nested records and collections reuse the same representation.
macro_rules! json_model {
    ($model:ty, $dto:ident, serialize $(, $rest:ident)*) => {
        impl serde_with::SerializeAs<$model> for super::JsonModel {
            fn serialize_as<S: serde::Serializer>(value: &$model, serializer: S) -> Result<S::Ok, S::Error> {
                $dto::serialize(value, serializer)
            }
        }
        json_model!($model, $dto $(, $rest)*);
    };
    ($model:ty, $dto:ident, deserialize) => {
        impl<'de> serde_with::DeserializeAs<'de, $model> for super::JsonModel {
            fn deserialize_as<D: serde::Deserializer<'de>>(deserializer: D) -> Result<$model, D::Error> {
                $dto::deserialize(deserializer)
            }
        }
    };
    ($model:ty, $dto:ident) => {};
}
macro_rules! string_ids {
    ($($id:ty),+) => {$(
        impl SerializeAs<$id> for JsonModel {
            fn serialize_as<S: Serializer>(value: &$id, serializer: S) -> Result<S::Ok,S::Error> {
                serializer.serialize_str(value.as_str())
            }
        }
        impl<'de> DeserializeAs<'de,$id> for JsonModel {
            fn deserialize_as<D: Deserializer<'de>>(deserializer:D) -> Result<$id,D::Error> {
                String::deserialize(deserializer).map(<$id>::from_raw)
            }
        }
    )+};
}
string_ids!(
    AgentId,
    GroupId,
    TaskId,
    InterruptId,
    crate::domain::ids::WorkItemId
);
impl<T> SerializeAs<Vec<T>> for JsonModel
where
    JsonModel: SerializeAs<T>,
{
    fn serialize_as<S: Serializer>(values: &Vec<T>, serializer: S) -> Result<S::Ok, S::Error> {
        Vec::<JsonModel>::serialize_as(values, serializer)
    }
}

struct ReportMetadataJson;
impl SerializeAs<Box<str>> for ReportMetadataJson {
    fn serialize_as<S: Serializer>(value: &Box<str>, serializer: S) -> Result<S::Ok, S::Error> {
        let raw: &serde_json::value::RawValue =
            serde_json::from_str(value).map_err(serde::ser::Error::custom)?;
        raw.serialize(serializer)
    }
}
impl<'de> DeserializeAs<'de, Box<str>> for ReportMetadataJson {
    fn deserialize_as<D: Deserializer<'de>>(deserializer: D) -> Result<Box<str>, D::Error> {
        Box::<serde_json::value::RawValue>::deserialize(deserializer).map(Into::into)
    }
}
mod agent;
mod coordinator;
mod interrupt;
mod task;
mod teardown;
mod work_item;
mod workspace;
pub(crate) use agent::{
    FindingSeverityDto, ReviewVerdictDto, RolePresetDto, StructuredFindingDto, StructuredReportDto,
    WorkspaceModeDto,
};
pub(crate) use coordinator::{
    DispatchPromptItemDto, DispatchWaitModeDto, SpawnAgentRequestDto, SteerOperationDto,
    WakeConditionDto,
};
pub(crate) use work_item::WorkItemStateDto;
pub(crate) use workspace::MergeStrategyDto;
