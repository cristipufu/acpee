//! Preserves the host’s stdio connection across downstream session expiry.

use super::mcp_http::{HttpEndpoint, Reply};
use crate::ports::error::AppError;
use serde_json::{Value, json};

struct Handshake {
    initialize: Value,
    version: String,
    initialized: Option<Value>,
}

pub(super) struct StdioSession<'a> {
    endpoint: HttpEndpoint<'a>,
    id: Option<String>,
    handshake: Option<Handshake>,
}

impl<'a> StdioSession<'a> {
    pub fn new(endpoint: HttpEndpoint<'a>) -> Self {
        Self {
            endpoint,
            id: None,
            handshake: None,
        }
    }

    async fn post(&self, wire: &str, request: &Value) -> Result<Reply, AppError> {
        let version = self
            .handshake
            .as_ref()
            .map(|handshake| handshake.version.as_str());
        self.endpoint
            .post(wire, request, self.id.as_deref(), version)
            .await
    }

    pub async fn forward(&mut self, wire: &str, request: &Value) -> Result<Vec<String>, AppError> {
        let reply = self.post(wire, request).await?;
        if self.id.is_some() && reply.session_missing(request) {
            return Ok(match self.recover(wire, request).await {
                Ok(frames) => frames,
                Err(error) => recovery_error(request, &error),
            });
        }
        self.accept(request, reply)
    }

    fn accept(&mut self, request: &Value, reply: Reply) -> Result<Vec<String>, AppError> {
        let frames = reply.frames(request)?;
        if let Some(id) = reply.session_id.as_ref() {
            self.id = Some(id.clone());
        }
        match request["method"].as_str() {
            Some("initialize") if reply.session_id.is_some() => {
                self.handshake = reply.negotiated_version(request).map(|version| Handshake {
                    initialize: request.clone(),
                    version,
                    initialized: None,
                });
            }
            Some("notifications/initialized")
                if reply.status.is_success()
                    && let Some(handshake) = &mut self.handshake =>
            {
                handshake.initialized = Some(request.clone());
            }
            _ => {}
        }
        Ok(frames)
    }

    /// Only an explicit rejection of our previous session permits one retry.
    /// Keep ownership of the old ID until the entire new handshake succeeds.
    async fn recover(&mut self, wire: &str, request: &Value) -> Result<Vec<String>, AppError> {
        let handshake = self.handshake.as_ref().ok_or_else(|| {
            AppError::Runtime("missing initialization for expired MCP session".into())
        })?;
        let id = handshake.reopen(&self.endpoint).await?;
        self.id = Some(id);
        let reply = self.post(wire, request).await?;
        if reply.session_missing(request) {
            return Err(AppError::Runtime(
                "daemon rejected the replacement MCP session".into(),
            ));
        }
        self.accept(request, reply)
    }
}

impl Handshake {
    async fn reopen(&self, endpoint: &HttpEndpoint<'_>) -> Result<String, AppError> {
        let init = &self.initialize;
        let reply = endpoint.post(&init.to_string(), init, None, None).await?;
        if reply.negotiated_version(init).as_deref() != Some(&self.version) {
            return Err(AppError::Runtime(format!(
                "MCP reinitialization did not negotiate {} (HTTP {})",
                self.version, reply.status
            )));
        }
        let id = reply.session_id.ok_or_else(|| {
            AppError::Runtime("MCP reinitialization returned no session ID".into())
        })?;
        if let Some(ready) = &self.initialized {
            let reply = endpoint
                .post(&ready.to_string(), ready, Some(&id), Some(&self.version))
                .await?;
            if reply.status != http::StatusCode::ACCEPTED {
                return Err(AppError::Runtime(format!(
                    "daemon rejected the initialized notification (HTTP {})",
                    reply.status
                )));
            }
        }
        Ok(id)
    }
}

fn recovery_error(request: &Value, error: &AppError) -> Vec<String> {
    tracing::warn!(%error, "could not forward MCP message after session expiry");
    match (request.get("method"), request.get("id")) {
        (Some(_), Some(id)) => vec![
            json!({"jsonrpc":"2.0", "id":id,
            "error":{"code":rmcp::model::ErrorCode::INTERNAL_ERROR.0, "message":format!("MCP session recovery failed: {error}")}})
            .to_string(),
        ],
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests;
