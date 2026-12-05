use crate::ports::activity_feed::ActivityFeed;
use rmcp::{
    ErrorData,
    model::{CustomRequest, CustomResult, ErrorCode},
};
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) const EXTENSION: &str = "io.modelcontextprotocol/events";
const NAME: &str = "acpee.activity";
const PAGE_LIMIT: usize = 256;
const NEXT_POLL_MS: u32 = 1000;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Poll {
    #[serde(default)]
    arguments: Arguments,
    cursor: Option<String>,
    max_events: Option<usize>,
    max_age_ms: Option<u64>,
}

const NOT_FOUND: ErrorCode = ErrorCode(-32023);
const UNSUPPORTED: ErrorCode = ErrorCode(-32026);

fn event_type() -> Value {
    let optional_id = json!({"type": ["string", "null"]});
    json!({
        "name": NAME, "delivery": ["poll"],
        "description": "Work item edits, worker turn transitions, interrupts and linked Git operations for this daemon.",
        "inputSchema": {"type":"object", "properties":{}, "additionalProperties": false},
        "payloadSchema": {
            "type": "object", "required": ["kind", "status"],
            "properties": {
                "kind": {"type": "string"}, "status": {"type": "string"},
                "work_item_id": optional_id, "task_id": optional_id, "agent_id": optional_id, "interrupt_id": optional_id
            }
        }
    })
}

fn validate_name(params: &Value, parts: Option<&http::request::Parts>) -> Result<(), ErrorData> {
    let name = params["name"]
        .as_str()
        .ok_or_else(|| ErrorData::invalid_params("event name is required", None))?;
    if let Some(parts) = parts {
        let mut headers = parts.headers.get_all("mcp-name").iter();
        if headers.next().and_then(|header| header.to_str().ok()) != Some(name)
            || headers.next().is_some()
        {
            return Err(ErrorData::header_mismatch(
                "Mcp-Name must match the event name",
                None,
            ));
        }
    }
    if name != NAME {
        return Err(ErrorData::new(
            NOT_FOUND,
            "unknown event type",
            Some(json!({"kind":"event"})),
        ));
    }
    Ok(())
}

fn poll(feed: &dyn ActivityFeed, params: Value) -> Result<CustomResult, ErrorData> {
    let Poll {
        arguments: Arguments {},
        cursor,
        max_events,
        max_age_ms,
    } = serde_json::from_value(params)
        .map_err(|error| ErrorData::invalid_params(error.to_string(), None))?;
    let limit = max_events.unwrap_or(PAGE_LIMIT).min(PAGE_LIMIT);
    if limit == 0 {
        return Err(ErrorData::invalid_params(
            "maxEvents must be positive",
            None,
        ));
    }
    let page = feed
        .poll_changes(cursor.as_deref(), max_age_ms, limit)
        .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
    let events: Vec<_> = page.changes.into_iter().map(|event| json!({
        "eventId": event.id, "name": NAME, "timestamp": event.timestamp,
        "data": {
            "kind": event.kind, "status": event.status, "work_item_id": event.work_item_id,
            "agent_id": event.agent_id, "task_id": event.task_id, "interrupt_id": event.interrupt_id
        }
    })).collect();
    Ok(CustomResult::new(json!({
        "resultType": "complete", "events": events, "cursor": page.cursor,
        "hasMore": page.has_more, "truncated": page.truncated, "nextPollMs": NEXT_POLL_MS
    })))
}

pub(super) fn handle(
    feed: &dyn ActivityFeed,
    request: CustomRequest,
    parts: Option<&http::request::Parts>,
) -> Result<CustomResult, ErrorData> {
    let params = request.params.unwrap_or_else(|| json!({}));
    match request.method.as_str() {
        "events/list" => {
            if !params["cursor"].is_null() {
                return Err(ErrorData::invalid_params("invalid event list cursor", None));
            }
            Ok(CustomResult::new(
                json!({"resultType":"complete","events":[event_type()]}),
            ))
        }
        "events/poll" => {
            validate_name(&params, parts)?;
            poll(feed, params)
        }
        "events/stream" | "events/subscribe" | "events/unsubscribe" => {
            validate_name(&params, parts)?;
            let mode = if request.method == "events/stream" {
                "push"
            } else {
                "webhook"
            };
            Err(ErrorData::new(
                UNSUPPORTED,
                "this event supports polling",
                Some(json!({"feature":"deliveryMode","value":mode})),
            ))
        }
        _ => Err(ErrorData::new(
            ErrorCode::METHOD_NOT_FOUND,
            request.method,
            None,
        )),
    }
}
