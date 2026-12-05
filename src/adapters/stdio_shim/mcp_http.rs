//! MCP request headers and HTTP-to-stdio response framing.

use crate::ports::error::AppError;
use bytes::Bytes;
use http::{Method, Request, StatusCode};
use http_body_util::Full;
use serde_json::Value;
use std::net::SocketAddr;

pub(super) struct HttpEndpoint<'a> {
    pub addr: SocketAddr,
    pub path: &'a str,
    pub bearer_token: Option<&'a str>,
}

impl HttpEndpoint<'_> {
    pub(super) async fn post(
        &self,
        body: &str,
        frame: &Value,
        session_id: Option<&str>,
        negotiated_version: Option<&str>,
    ) -> Result<Reply, AppError> {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(self.path)
            .header(http::header::HOST, self.addr.to_string())
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::ACCEPT, "application/json, text/event-stream");

        if let Some(version) = frame["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"]
            .as_str()
            .or(negotiated_version)
        {
            builder = builder.header("MCP-Protocol-Version", version);
        }
        if let Some(method) = frame["method"].as_str() {
            builder = builder.header("Mcp-Method", method);
        }
        let routing_name = match frame["method"].as_str() {
            Some("tasks/get" | "tasks/update" | "tasks/cancel") => {
                frame["params"]["taskId"].as_str()
            }
            _ => frame["params"]["name"].as_str(),
        };
        if let Some(name) = routing_name {
            builder = builder.header("Mcp-Name", name);
        }

        if let Some(sid) = session_id {
            builder = builder.header("Mcp-Session-Id", sid);
        }
        if let Some(token) = self.bearer_token {
            builder = builder.header(http::header::AUTHORIZATION, format!("Bearer {token}"));
        }

        let req = builder
            .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
            .map_err(|e| AppError::Runtime(format!("invalid HTTP request: {e}")))?;

        let (parts, body) = super::send_http(self.addr, req).await?.into_parts();
        let status = parts.status;
        let session_id = parts
            .headers
            .get("mcp-session-id")
            .filter(|_| status.is_success())
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned);
        let content_type = parts
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        Ok(Reply {
            status,
            session_id,
            content_type,
            body,
        })
    }
}

pub(super) struct Reply {
    pub status: StatusCode,
    pub session_id: Option<String>,
    content_type: String,
    body: Bytes,
}

impl Reply {
    pub(super) fn frames(&self, request: &Value) -> Result<Vec<String>, AppError> {
        stdio_response_frames(request, self.status, &self.content_type, &self.body)
    }

    pub(super) fn negotiated_version(&self, request: &Value) -> Option<String> {
        if !self.status.is_success() {
            return None;
        }
        self.frames(request).ok()?.iter().find_map(|frame| {
            let response: Value = serde_json::from_str(frame).ok()?;
            if response.get("id") != request.get("id") {
                return None;
            }
            response["result"]["protocolVersion"]
                .as_str()
                .map(str::to_owned)
        })
    }

    pub(super) fn session_missing(&self, request: &Value) -> bool {
        if self.status != StatusCode::NOT_FOUND {
            return false;
        }
        // rmcp also maps JSON-RPC METHOD_NOT_FOUND to HTTP 404. A correlated
        // reply belongs to the host. Only a transport rejection permits replay.
        !self
            .frames(request)
            .unwrap_or_default()
            .iter()
            .any(|frame| {
                serde_json::from_str::<Value>(frame).is_ok_and(|rpc| {
                    rpc["jsonrpc"] == "2.0"
                        && rpc.get("id").is_some()
                        && rpc.get("id") == request.get("id")
                        && (rpc.get("result").is_some() || rpc["error"]["code"].is_number())
                })
            })
    }
}

fn is_jsonrpc_notification(frame: &serde_json::Value) -> bool {
    frame["jsonrpc"] == "2.0"
        && frame["method"].is_string()
        && frame.get("id").is_none()
        && frame
            .get("params")
            .is_none_or(|params| params.is_object() || params.is_array())
}

fn stdio_response_frames(
    frame: &serde_json::Value,
    status: StatusCode,
    content_type: &str,
    body: &[u8],
) -> Result<Vec<String>, AppError> {
    if status == StatusCode::ACCEPTED {
        return Ok(Vec::new());
    }
    if is_jsonrpc_notification(frame) {
        if status == StatusCode::BAD_REQUEST {
            tracing::warn!(method = %frame["method"], %status, "daemon rejected MCP notification");
            return Ok(Vec::new());
        }
        return Err(AppError::Runtime(format!(
            "unexpected HTTP {status} for MCP notification"
        )));
    }

    let text = String::from_utf8_lossy(body);
    if content_type.contains("text/event-stream") {
        return Ok(extract_sse_data_frames(&text));
    }
    let compact = text.trim();
    if compact.is_empty() {
        return Ok(Vec::new());
    }
    let response: serde_json::Value = serde_json::from_str(compact).map_err(|_| {
        AppError::Runtime(format!("daemon returned non-JSON response (HTTP {status})"))
    })?;
    Ok(vec![response.to_string()])
}

fn extract_sse_data_frames(sse_body: &str) -> Vec<String> {
    let mut frames = Vec::new();
    let mut current_data = Vec::new();
    for line in sse_body.lines() {
        if line.is_empty() {
            if !current_data.is_empty() {
                let joined = current_data.join("\n");
                if !joined.trim().is_empty() {
                    frames.push(joined);
                }
                current_data.clear();
            }
        } else if let Some(rest) = line.strip_prefix("data:") {
            current_data.push(rest.trim_start().to_string());
        }
    }
    if !current_data.is_empty() {
        let joined = current_data.join("\n");
        if !joined.trim().is_empty() {
            frames.push(joined);
        }
    }
    frames
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_notification_discards_the_http_bad_request_body() -> Result<(), AppError> {
        let notification = json!({"jsonrpc":"2.0","method":"example"});
        let error =
            json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}});
        let body = error.to_string();
        let decode = |frame: &serde_json::Value, status| {
            stdio_response_frames(frame, status, "application/json", body.as_bytes())
        };
        assert!(decode(&notification, StatusCode::BAD_REQUEST)?.is_empty());
        for frame in [
            json!({"jsonrpc":"2.0","method":"example","id":null}),
            json!({"jsonrpc":"2.0","method":"example","params":false}),
        ] {
            assert_eq!(decode(&frame, StatusCode::BAD_REQUEST)?, [body.as_str()]);
        }
        assert!(decode(&notification, StatusCode::UNAUTHORIZED).is_err());
        assert!(decode(&notification, StatusCode::INTERNAL_SERVER_ERROR).is_err());
        Ok(())
    }
}
