use crate::adapters::mcp_coordinator::CoordinatorMcpServer;
use crate::adapters::mcp_worker::WorkerMcpServer;
use crate::app::orchestrator::{OrchestratorConfig, OrchestratorService};
use crate::infra::acp_runtime::StdioAcpRuntime;
use crate::infra::git_worktree::GitWorkspaceManager;
use crate::infra::profile_catalog::StaticProfileCatalog;
use crate::infra::sqlite_repo::SqliteStateRepository;
use crate::ports::error::AppError;
use rmcp::ServerHandler;
use rmcp::model::Tool;
use rmcp::task_manager::TaskManager;
use serde_json::Value;
use std::sync::Arc;
use tempfile::tempdir;

fn build_test_orchestrator(
    state_dir: &std::path::Path,
) -> Result<Arc<OrchestratorService>, AppError> {
    let repo = Arc::new(SqliteStateRepository::open(&state_dir.join("acpee.db"))?);
    Ok(OrchestratorService::new(
        OrchestratorConfig {
            daemon_base_url: "http://127.0.0.1:43170".into(),
            acpee_executable: std::env::current_exe()?,
        },
        Arc::new(StdioAcpRuntime),
        Arc::new(GitWorkspaceManager::new(state_dir.to_path_buf())),
        repo,
        Arc::new(StaticProfileCatalog::with_builtins()),
    ))
}

fn check_tool_contract(tool: &Tool) -> Result<(), AppError> {
    let name = tool.name.as_ref();
    assert!(
        tool.title.as_deref().is_some_and(|t| !t.trim().is_empty()),
        "tool `{name}` must have a non-empty human-readable title"
    );
    let desc = tool.description.as_deref().unwrap_or("");
    assert!(
        desc.len() >= 100,
        "tool `{name}` description is too terse ({} chars); explain when & how the LLM should call it: {desc}",
        desc.len()
    );
    assert!(
        tool.annotations
            .as_ref()
            .and_then(|a| a.read_only_hint)
            .is_some(),
        "tool `{name}` must explicitly set `annotations.read_only_hint`"
    );

    let schema = tool.schema_as_json_value();
    assert!(
        schema.get("oneOf").is_none() && schema.get("anyOf").is_none(),
        "tool `{name}` top-level input_schema must not contain oneOf/anyOf: {schema}"
    );

    if let Some(props) = schema.get("properties").and_then(Value::as_object) {
        for (prop_name, prop_schema) in props {
            check_property_documented(name, prop_name, prop_schema, &schema)?;
        }
    }
    Ok(())
}

fn check_property_documented(
    tool_name: &str,
    prop_name: &str,
    prop_schema: &Value,
    root_schema: &Value,
) -> Result<(), AppError> {
    let has_direct_desc = prop_schema
        .get("description")
        .and_then(Value::as_str)
        .is_some_and(|d| !d.trim().is_empty());
    if has_direct_desc {
        return Ok(());
    }

    let ref_target = prop_schema.get("$ref").and_then(Value::as_str).or_else(|| {
        prop_schema
            .get("allOf")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|item| item.get("$ref"))
            .and_then(Value::as_str)
    });
    if let Some(ref_path) = ref_target
        && let Some(def_name) = ref_path.strip_prefix("#/$defs/")
        && let Some(def_obj) = root_schema.get("$defs").and_then(|d| d.get(def_name))
        && def_obj
            .get("description")
            .and_then(Value::as_str)
            .is_some_and(|d| !d.trim().is_empty())
    {
        return Ok(());
    }

    Err(AppError::Runtime(format!(
        "tool `{tool_name}` parameter `{prop_name}` is missing a JSON Schema description! Schema: {prop_schema}"
    )))
}

#[test]
fn coordinator_and_worker_mcp_tools_have_rich_self_documenting_schemas_and_instructions()
-> Result<(), AppError> {
    let dir = tempdir()?;
    let orch = build_test_orchestrator(dir.path())?;

    let coord = CoordinatorMcpServer::new(Arc::clone(&orch), TaskManager::new());
    let coord_info = coord.get_info();
    let coord_instructions = coord_info.instructions.as_deref().unwrap_or("");
    assert!(
        coord_instructions.contains("Builder => Reviewer")
            && coord_instructions.contains("requires_human_elicitation"),
        "Coordinator ServerConfig.instructions must document workflows and interrupt safety rules"
    );

    let expected_coord_tools = [
        "list_profiles",
        "spawn_agents",
        "dispatch_prompts",
        "await_events",
        "resolve_interrupt",
        "steer_or_cancel",
        "inspect_agent",
        "merge_worktree",
    ];
    for name in expected_coord_tools {
        let tool = coord
            .get_tool(name)
            .ok_or_else(|| AppError::Runtime(format!("missing coordinator MCP tool `{name}`")))?;
        check_tool_contract(&tool)?;
    }

    let worker = WorkerMcpServer::new(orch);
    let worker_info = worker.get_info();
    let worker_instructions = worker_info.instructions.as_deref().unwrap_or("");
    assert!(
        worker_instructions.contains("ask_coordinator")
            && worker_instructions.contains("submit_structured_output"),
        "Worker ServerConfig.instructions must guide sub-agents on callback tools"
    );

    for name in ["ask_coordinator", "submit_structured_output"] {
        let tool = worker.get_tool(name).ok_or_else(|| {
            AppError::Runtime(format!("missing worker loopback MCP tool `{name}`"))
        })?;
        check_tool_contract(&tool)?;
    }

    Ok(())
}
