use super::{
    StdioAcpSession,
    settings::{self, Setting},
};
use crate::domain::ids::AgentId;
use crate::ports::error::AppError;
use crate::ports::profiles::{HarnessProfile, ProfileOptions};
use agent_client_protocol_schema::v1::{
    NewSessionRequest, SessionConfigKind, SessionConfigOption, SessionConfigOptionValue, SessionId,
    SessionModeState, SessionOptionsRequest, SessionOptionsResponse, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse,
};
use serde_json::json;
use std::path::Path;

pub(in crate::infra) async fn discover_profile_options(
    profile: &HarnessProfile,
    model: Option<&str>,
    cwd: &Path,
) -> Result<ProfileOptions, AppError> {
    let probe = StdioAcpSession::launch(profile, cwd, AgentId::generate(), None).await?;
    let result = async {
        let init = probe.initialize(profile).await?;
        if model.is_none()
            && profile.default_config_options.is_empty()
            && init
                .agent_capabilities
                .session_capabilities
                .options
                .is_some()
        {
            let value = probe
                .handshake_request("session/options", &SessionOptionsRequest::new(cwd))
                .await?;
            let response: SessionOptionsResponse = serde_json::from_value(value)
                .map_err(|e| AppError::Runtime(format!("invalid session/options response: {e}")))?;
            return Ok(settings::describe(
                &response.config_options.unwrap_or_default(),
            ));
        }
        // Model-dependent options (and older peers) require an unprompted session.
        let response = probe.new_session(&NewSessionRequest::new(cwd)).await?;
        let mut options = response.config_options.unwrap_or_default();
        probe
            .apply_selections(profile, &response.session_id, &mut options, model, None)
            .await?;
        Ok(settings::describe(&options))
    }
    .await;
    probe.finish(result).await
}

fn verify_setting(
    settings: &[SessionConfigOption],
    kind: Setting,
    requested: &str,
) -> Result<(), AppError> {
    let actual = kind
        .find(settings)
        .map(|s| s.select.current_value.0.as_ref());
    if actual == Some(requested) {
        return Ok(());
    }
    Err(AppError::Runtime(format!(
        "requested {} {requested:?}, harness reported {}",
        kind.name(),
        actual.unwrap_or("no selection")
    )))
}

impl StdioAcpSession {
    pub(super) async fn configure_worker(
        &self,
        profile: &HarnessProfile,
        id: &SessionId,
        mut settings: Vec<SessionConfigOption>,
        modes: Option<&SessionModeState>,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<(), AppError> {
        let (model, effort) = self
            .apply_selections(profile, id, &mut settings, model, effort)
            .await?;
        if profile.id == "claude" {
            self.select_claude_mode(id, &mut settings, modes).await?;
        }
        if let Some(value) = model {
            verify_setting(&settings, Setting::Model, &value)?;
        }
        if let Some(value) = effort {
            verify_setting(&settings, Setting::Effort, &value)?;
        }
        Ok(())
    }

    async fn apply_selections(
        &self,
        profile: &HarnessProfile,
        id: &SessionId,
        settings: &mut Vec<SessionConfigOption>,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<(Option<String>, Option<String>), AppError> {
        let defaults = &profile.default_config_options;
        for (key, value) in defaults {
            if key != "model" && key != "effort" {
                *settings = self.configure_session(id, key, value).await?;
            }
        }
        let model = model.or_else(|| defaults.get("model").map(String::as_str));
        let effort = effort.or_else(|| defaults.get("effort").map(String::as_str));
        let selected_model = self
            .apply_setting(id, settings, Setting::Model, model)
            .await?;
        let selected_effort = self
            .apply_setting(id, settings, Setting::Effort, effort)
            .await?;
        Ok((selected_model, selected_effort))
    }

    async fn apply_setting(
        &self,
        id: &SessionId,
        settings: &mut Vec<SessionConfigOption>,
        kind: Setting,
        requested: Option<&str>,
    ) -> Result<Option<String>, AppError> {
        let Some(requested) = requested else {
            return Ok(None);
        };
        let Some(selector) = kind.find(settings) else {
            // Previous harnesses accept a model override without advertising a selector.
            if matches!(kind, Setting::Model) {
                *settings = self.configure_session(id, "model", requested).await?;
                if kind.find(settings).is_none() {
                    return Ok(None);
                }
                verify_setting(settings, kind, requested)?;
                return Ok(Some(requested.to_owned()));
            }
            return Err(AppError::Runtime(format!(
                "harness does not advertise an effort selector for the selected model (requested {requested:?})"
            )));
        };
        let value = selector.resolve(requested)?;
        if selector.select.current_value.0.as_ref() != value {
            *settings = self.configure_session(id, selector.id, &value).await?;
            verify_setting(settings, kind, &value)?;
        }
        Ok(Some(value))
    }

    pub(super) async fn configure_session(
        &self,
        session: &SessionId,
        id: &str,
        value: &str,
    ) -> Result<Vec<SessionConfigOption>, AppError> {
        let request = SetSessionConfigOptionRequest::new(
            session.clone(),
            id.to_owned(),
            SessionConfigOptionValue::from(value),
        );
        let model_override = (id == self.output.model_selector()).then(|| value.to_owned());
        let response = tokio::time::timeout(
            super::ACP_HANDSHAKE_TIMEOUT,
            self.send_rpc("session/set_config_option", &request, model_override),
        )
        .await
        .map_err(|_| AppError::Runtime("ACP `session/set_config_option` timed out".into()))?
        .map_err(|e| AppError::Runtime(format!("setting {id} to {value:?}: {e}")))?;
        // Some older workers acknowledge the write without returning a selector list.
        if response.get("configOptions").is_none() {
            return Ok(vec![]);
        }
        serde_json::from_value::<SetSessionConfigOptionResponse>(response)
            .map(|r| r.config_options)
            .map_err(|e| {
                AppError::Runtime(format!("invalid session/set_config_option response: {e}"))
            })
    }

    async fn select_claude_mode(
        &self,
        session: &SessionId,
        settings: &mut Vec<SessionConfigOption>,
        legacy: Option<&SessionModeState>,
    ) -> Result<(), AppError> {
        // Auto runs Claude's classifier. Accounts and models offer different fallback modes.
        const MODES: [&str; 3] = ["auto", "bypassPermissions", "acceptEdits"];
        if let Some(setting) = settings
            .iter()
            .find(|setting| setting.id.0.as_ref() == "mode")
            && let SessionConfigKind::Select(select) = &setting.kind
        {
            let options = settings::choices(select);
            let preferred = MODES
                .into_iter()
                .find(|id| options.iter().any(|o| o.value.0.as_ref() == *id));
            if let Some(id) = preferred
                && select.current_value.0.as_ref() != id
            {
                *settings = self.configure_session(session, "mode", id).await?;
            }
        } else if let Some(modes) = legacy
            && let Some(id) = MODES
                .into_iter()
                .find(|id| modes.available_modes.iter().any(|m| m.id.0.as_ref() == *id))
            && modes.current_mode_id.0.as_ref() != id
        {
            self.handshake_request(
                "session/set_mode",
                &json!({"sessionId":session, "modeId":id}),
            )
            .await?;
        }
        Ok(())
    }
}
