use crate::app::orchestrator::OrchestratorService;
use crate::domain::agent::StructuredReport;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ErrorData as McpError, ServerHandler, schemars, tool, tool_handler, tool_router};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

const WORKER_INSTRUCTIONS: &str = "\
You are a coordinated sub-agent session managed by `acpee` on behalf of a parent Coordinator agent.

Rules for collaborating with your Coordinator:
1. NEVER guess on ambiguous requirements, product decisions, or cross-module contracts: call `ask_coordinator` mid-turn. It blocks until the Coordinator replies and returns the answer inline so you can keep working without losing context.
2. When acting as a Reviewer or Advisor (or whenever asked for structured findings/verdicts), call `submit_structured_output` BEFORE ending your turn so your typed `verdict`, `summary`, and `findings` are recorded on the task result.";

#[serde_with::serde_as]
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct ReportInput(
    #[serde_as(as = "crate::wire::JsonModel")]
    #[schemars(with = "crate::wire::StructuredReportDto")]
    StructuredReport,
);

/// Input payload for `ask_coordinator`.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct AskCoordinatorParams {
    /// Specific architectural, scope, or requirements question for the parent Coordinator. Keep concise and self-contained.
    pub question: String,
    /// Suggested answers, e.g. `["Keep the public API", "Rename the method"]`. Omit or pass [] for an open-ended question. The coordinator replies with free text in either case.
    #[serde(default)]
    pub choices: Vec<String>,
    /// Optional file paths, trade-off notes, or code snippet giving the Coordinator enough context to decide without re-reading the repo.
    #[serde(default)]
    pub context: Option<String>,
}

#[derive(Clone)]
pub struct WorkerMcpServer {
    orchestrator: Arc<OrchestratorService>,
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl WorkerMcpServer {
    #[must_use]
    pub fn new(orchestrator: Arc<OrchestratorService>) -> Self {
        Self {
            orchestrator,
            tool_router: Self::tool_router(),
        }
    }

    #[tool(
        name = "ask_coordinator",
        title = "Ask Parent Coordinator",
        description = "Pause your current turn to ask the parent Coordinator agent a clarifying question about requirements, architecture, or scope, and receive its answer inline as the tool result. Prefer calling this over guessing or ending your turn early with an unanswered question.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn ask_coordinator(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(params): Parameters<AskCoordinatorParams>,
    ) -> Result<CallToolResult, McpError> {
        let Some(token) = extract_bearer_token(&parts.headers) else {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "missing Authorization: Bearer worker token",
            )]));
        };
        match self
            .orchestrator
            .permissions
            .ask_coordinator(&token, params.question, params.choices, params.context)
            .await
        {
            Ok(answer) => Ok(CallToolResult::success(vec![ContentBlock::text(answer)])),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        name = "submit_structured_output",
        title = "Submit Structured Review or Advisory Report",
        description = "Record a typed StructuredReport (`verdict`, `summary`, file/line `findings`, and optional `metadata`) onto your current task before ending your turn. Reviewers MUST set `verdict` to `\"approved\"` or `\"changes_requested\"`; Advisors should populate `findings` ordered by severity.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn submit_structured_output(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(report): Parameters<ReportInput>,
    ) -> Result<CallToolResult, McpError> {
        let Some(token) = extract_bearer_token(&parts.headers) else {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "missing Authorization: Bearer worker token",
            )]));
        };
        match self
            .orchestrator
            .turns
            .submit_structured_output(&token, report.0)
        {
            Ok(()) => Ok(CallToolResult::success(vec![ContentBlock::text(
                json!({ "status": "recorded" }).to_string(),
            )])),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for WorkerMcpServer {
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder().enable_tools().build();
        ServerConfig::new(capabilities)
            .with_server_info(Implementation::new(
                "acpee-worker",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(WORKER_INSTRUCTIONS)
    }
}

fn extract_bearer_token(headers: &http::HeaderMap) -> Option<String> {
    let raw = headers.get(http::header::AUTHORIZATION)?.to_str().ok()?;
    let stripped = raw
        .strip_prefix("Bearer ")
        .or_else(|| raw.strip_prefix("bearer "))?;
    let trimmed = stripped.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}
