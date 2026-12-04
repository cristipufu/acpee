use super::*;
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_util::task::AbortOnDropHandle;

const VERSION: &str = "2025-11-25";

#[derive(Default)]
struct Exchange {
    replies: VecDeque<Response>,
    received: Vec<(Option<String>, Value)>,
    versions: Vec<Option<String>>,
}

struct Daemon {
    addr: std::net::SocketAddr,
    exchange: Arc<Mutex<Exchange>>,
    _server: AbortOnDropHandle<std::io::Result<()>>,
}

impl Daemon {
    async fn start(replies: Vec<Response>) -> Result<Self> {
        let exchange = Arc::new(Mutex::new(Exchange {
            replies: replies.into(),
            ..Default::default()
        }));
        let router = Router::new()
            .route("/mcp", post(serve))
            .with_state(Arc::clone(&exchange));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server =
            AbortOnDropHandle::new(tokio::spawn(
                async move { axum::serve(listener, router).await },
            ));
        Ok(Self {
            addr,
            exchange,
            _server: server,
        })
    }

    fn session(&self) -> StdioSession<'_> {
        StdioSession::new(HttpEndpoint {
            addr: self.addr,
            path: "/mcp",
            bearer_token: Some("local-test"),
        })
    }
}

async fn serve(
    State(exchange): State<Arc<Mutex<Exchange>>>,
    headers: HeaderMap,
    Json(frame): Json<Value>,
) -> Response {
    if headers
        .get("Authorization")
        .and_then(|header| header.to_str().ok())
        != Some("Bearer local-test")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let id = headers
        .get("Mcp-Session-Id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let mut exchange = exchange.lock().await;
    exchange.received.push((id, frame));
    exchange.versions.push(
        headers
            .get("MCP-Protocol-Version")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    );
    exchange
        .replies
        .pop_front()
        .unwrap_or_else(|| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn init_reply(id: &'static str) -> Response {
    (
        [("mcp-session-id", id)],
        Json(response("init", json!({"protocolVersion":VERSION}))),
    )
        .into_response()
}

fn response(id: &str, result: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":result})
}

fn missing() -> Response {
    (StatusCode::NOT_FOUND, "Not Found: Session not found").into_response()
}

fn initialize() -> Value {
    json!({"jsonrpc":"2.0","id":"init","method":"initialize","params":{
        "protocolVersion":VERSION,"capabilities":{"roots":{"listChanged":true}},
        "clientInfo":{"name":"original host","version":"1"}
    }})
}

fn ready() -> Value {
    json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}})
}

fn call() -> Value {
    json!({"jsonrpc":"2.0","id":"tool","method":"tools/call","params":{"name":"task","arguments":{}}})
}

async fn send(session: &mut StdioSession<'_>, frame: &Value) -> Result<Vec<Value>> {
    session
        .forward(&frame.to_string(), frame)
        .await?
        .iter()
        .map(|wire| serde_json::from_str(wire).context("invalid reply to stdio host"))
        .collect()
}

#[tokio::test]
async fn expiry_replays_the_handshake_privately_and_retries_the_rejected_request_once() -> Result<()>
{
    let ok = response("tool", json!({"ok":true}));
    let daemon = Daemon::start(vec![
        init_reply("first"),
        StatusCode::ACCEPTED.into_response(),
        missing(),
        init_reply("second"),
        StatusCode::ACCEPTED.into_response(),
        Json(ok.clone()).into_response(),
        Json(ok.clone()).into_response(),
    ])
    .await?;
    let mut session = daemon.session();
    assert_eq!(send(&mut session, &initialize()).await?.len(), 1);
    assert!(send(&mut session, &ready()).await?.is_empty());
    assert_eq!(
        send(&mut session, &call()).await?,
        std::slice::from_ref(&ok)
    );
    assert_eq!(send(&mut session, &call()).await?, [ok]);
    let exchange = daemon.exchange.lock().await;
    assert_eq!(
        exchange
            .versions
            .iter()
            .map(Option::as_deref)
            .collect::<Vec<_>>(),
        [
            None,
            Some(VERSION),
            Some(VERSION),
            None,
            Some(VERSION),
            Some(VERSION),
            Some(VERSION)
        ]
    );
    let sent: Vec<_> = exchange
        .received
        .iter()
        .map(|(id, frame)| (id.as_deref(), frame.clone()))
        .collect();
    assert_eq!(
        sent,
        [
            (None, initialize()),
            (Some("first"), ready()),
            (Some("first"), call()),
            (None, initialize()),
            (Some("second"), ready()),
            (Some("second"), call()),
            (Some("second"), call()),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn failed_recovery_is_a_correlated_error_and_leaves_the_host_connected() -> Result<()> {
    let ok = response("tool", json!({}));
    let daemon = Daemon::start(vec![
        init_reply("first"),
        missing(),
        StatusCode::FORBIDDEN.into_response(),
        missing(),
        init_reply("second"),
        missing(),
        Json(ok.clone()).into_response(),
    ])
    .await?;
    let mut session = daemon.session();
    send(&mut session, &initialize()).await?;
    for _ in 0..2 {
        let failed = send(&mut session, &call()).await?;
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0]["id"], "tool");
        assert_eq!(
            failed[0]["error"]["code"],
            rmcp::model::ErrorCode::INTERNAL_ERROR.0
        );
    }
    assert_eq!(send(&mut session, &call()).await?, [ok]);
    assert!(daemon.exchange.lock().await.replies.is_empty());
    Ok(())
}

#[tokio::test]
async fn application_errors_and_ambiguous_http_failures_do_not_replay_a_call() -> Result<()> {
    let error =
        json!({"jsonrpc":"2.0","id":"tool","error":{"code":-32601,"message":"unknown method"}});
    let daemon = Daemon::start(vec![
        init_reply("one"),
        (StatusCode::NOT_FOUND, Json(error.clone())).into_response(),
        (StatusCode::BAD_GATEWAY, "gateway failed").into_response(),
    ])
    .await?;
    let mut session = daemon.session();
    send(&mut session, &initialize()).await?;
    assert_eq!(send(&mut session, &call()).await?, [error]);
    assert!(send(&mut session, &call()).await.is_err());
    assert_eq!(daemon.exchange.lock().await.received.len(), 3);
    Ok(())
}

#[tokio::test]
async fn expiry_before_initialized_replays_the_notification_once_and_remembers_it() -> Result<()> {
    let ok = response("tool", json!({}));
    let daemon = Daemon::start(vec![
        init_reply("one"),
        missing(),
        init_reply("two"),
        StatusCode::ACCEPTED.into_response(),
        missing(),
        init_reply("three"),
        StatusCode::ACCEPTED.into_response(),
        Json(ok.clone()).into_response(),
    ])
    .await?;
    let mut session = daemon.session();
    send(&mut session, &initialize()).await?;
    assert!(send(&mut session, &ready()).await?.is_empty());
    assert_eq!(send(&mut session, &call()).await?, [ok]);
    let exchange = daemon.exchange.lock().await;
    assert_eq!(
        exchange
            .received
            .iter()
            .filter(|(_, message)| message == &ready())
            .map(|(id, _)| id.as_deref())
            .collect::<Vec<_>>(),
        [Some("one"), Some("two"), Some("three")]
    );
    Ok(())
}
