use crate::domain::ids::{InterruptId, WorkerToken};
use crate::domain::interrupt::InterruptRecord;
use rmcp::ErrorData;
use rmcp::model::{
    ElicitRequest, ElicitRequestParams, InputRequest, InputRequests, InputRequiredResult,
    InputResponses, RequestStateCodec,
};
use serde_json::json;

#[derive(Clone)]
pub(super) struct HumanConfirmation(RequestStateCodec);

impl HumanConfirmation {
    pub fn new() -> Self {
        Self(RequestStateCodec::new_unchecked(
            WorkerToken::generate().expose_secret().as_bytes(),
        ))
    }

    pub fn request(&self, record: &InterruptRecord) -> Result<InputRequiredResult, ErrorData> {
        let internal = |e: serde_json::Error| ErrorData::internal_error(e.to_string(), None);
        let schema = serde_json::from_value(json!({
            "type": "object",
            "properties": {"approve": {"type": "boolean", "title": "Approve this one invocation?", "default": false}},
            "required": ["approve"]
        })).map_err(internal)?;
        let details =
            serde_json::to_string_pretty(&crate::wire::encode(&record.kind)).map_err(internal)?;
        let request = ElicitRequest::new(ElicitRequestParams::FormElicitationParams {
            meta: None,
            message: format!("Worker {} requests permission.\n{details}", record.agent_id),
            requested_schema: schema,
        });
        let mut requests = InputRequests::new();
        requests.insert("permission".into(), InputRequest::Elicitation(request));
        let state = self
            .0
            .seal_json(&record.id.as_str())
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        Ok(InputRequiredResult::new(Some(requests), Some(state)))
    }

    pub fn read_answer(
        &self,
        id: &InterruptId,
        state: &str,
        responses: Option<&InputResponses>,
    ) -> Result<bool, ErrorData> {
        let confirmed: String = self
            .0
            .open_json(state)
            .map_err(|_| ErrorData::invalid_params("invalid human confirmation state", None))?;
        if confirmed != id.as_str() {
            return Err(ErrorData::invalid_params(
                "confirmation belongs to another interrupt",
                None,
            ));
        }
        let answer = responses
            .and_then(|r| r.get("permission"))
            .ok_or_else(|| ErrorData::invalid_params("missing host elicitation response", None))?;
        match answer["action"].as_str() {
            Some("decline" | "cancel") => Ok(false),
            Some("accept") => answer["content"]["approve"]
                .as_bool()
                .ok_or_else(|| ErrorData::invalid_params("expected boolean approval", None)),
            _ => Err(ErrorData::invalid_params(
                "invalid host elicitation action",
                None,
            )),
        }
    }
}
