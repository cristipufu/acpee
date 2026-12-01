use super::{lock_unpoisoned, settings::Setting};
use crate::domain::agent::ModelSelection;
use agent_client_protocol_schema::v1::{SessionConfigOption, SetSessionConfigOptionResponse};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Mutex;

/// Output shared with callers. The single stdout reader applies configuration frames in wire order.
#[derive(Default)]
pub(super) struct SessionOutput {
    pub turn_text: Mutex<String>,
    config: Mutex<ObservedConfig>,
}

#[derive(Default)]
struct ObservedConfig {
    session_id: Option<String>,
    model_selector: Option<String>,
    legacy_model: Option<String>,
    selection: ModelSelection,
}

impl SessionOutput {
    pub fn selection(&self) -> ModelSelection {
        lock_unpoisoned(&self.config).selection.clone()
    }

    pub fn model_selector(&self) -> String {
        lock_unpoisoned(&self.config)
            .model_selector
            .clone()
            .unwrap_or_else(|| "model".into())
    }

    pub fn observe_reply(
        &self,
        method: &str,
        result: &Value,
        accepted_model: Option<String>,
    ) -> Option<ModelSelection> {
        if !matches!(method, "session/new" | "session/set_config_option") {
            return None;
        }
        let mut config = lock_unpoisoned(&self.config);
        if method == "session/new" {
            config.session_id = result
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::to_owned);
        }
        let legacy_model = result
            .pointer("/models/currentModelId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let fallback_model = legacy_model.or(accepted_model);
        if result.get("configOptions").is_none() && fallback_model.is_none() {
            return None;
        }
        let options = SetSessionConfigOptionResponse::deserialize(result).ok();
        config.replace(
            options
                .as_ref()
                .map_or(&[], |o| o.config_options.as_slice()),
            fallback_model,
        )
    }

    pub fn observe_update(
        &self,
        session_id: &str,
        options: &[SessionConfigOption],
    ) -> Option<ModelSelection> {
        let mut config = lock_unpoisoned(&self.config);
        if config.session_id.as_deref() != Some(session_id) {
            return None;
        }
        config.replace(options, None)
    }
}

impl ObservedConfig {
    fn replace(
        &mut self,
        options: &[SessionConfigOption],
        fallback_model: Option<String>,
    ) -> Option<ModelSelection> {
        let model = Setting::Model.find(options);
        self.model_selector = model.as_ref().map(|s| s.id.to_owned());
        // Old harnesses report the model separately. An unrelated option list does not revoke it.
        if model.is_some() {
            self.legacy_model = None;
        } else if fallback_model.is_some() {
            self.legacy_model = fallback_model;
        }
        let next = ModelSelection {
            model: model
                .map(|s| s.select.current_value.0.to_string())
                .or_else(|| self.legacy_model.clone()),
            effort: Setting::Effort
                .find(options)
                .map(|s| s.select.current_value.0.to_string()),
        };
        if self.selection == next {
            return None;
        }
        self.selection = next.clone();
        Some(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn legacy_model_survives_option_updates_until_a_model_selector_supersedes_it() {
        let output = SessionOutput::default();
        output.observe_reply(
            "session/new",
            &json!({"sessionId":"s","models":{"currentModelId":"legacy"}}),
            None,
        );
        output.observe_update("s", &[]);
        assert_eq!(output.selection().model.as_deref(), Some("legacy"));

        output.observe_reply("session/set_config_option", &json!({"configOptions":[{
            "id":"engine","name":"Model","category":"model","type":"select","currentValue":"new","options":[]
        }]}), None);
        assert_eq!(output.selection().model.as_deref(), Some("new"));
        output.observe_update("s", &[]);
        assert_eq!(output.selection(), ModelSelection::default());
    }
}
