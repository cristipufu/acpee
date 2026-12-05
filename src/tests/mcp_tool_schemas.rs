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

    check_input_properties(name, &schema);
    if name == "await_events" {
        let field = &schema["properties"]["wake_on"];
        let modes = schema
            .pointer("/$defs/WakeCondition/oneOf")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                AppError::Runtime("wake_on must advertise its available modes".into())
            })?;
        for mode in modes {
            let value = mode["const"]
                .as_str()
                .ok_or_else(|| AppError::Runtime("expected a named wake mode".into()))?;
            assert!(
                field["description"]
                    .as_str()
                    .is_some_and(|text| text.contains(value)),
                "wake_on must explain {value}"
            );
        }
    }
    Ok(())
}

fn check_input_properties(path: &str, schema: &Value) {
    if let Some(properties) = schema["properties"].as_object() {
        for (name, field) in properties {
            let path = format!("{path}.{name}");
            assert!(
                field["description"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty()),
                "{path} needs a parameter description in tools/list"
            );
            check_input_properties(&path, field);
        }
    }
    if let Some(definitions) = schema["$defs"].as_object() {
        for (name, definition) in definitions {
            check_input_properties(&format!("{path}#{name}"), definition);
        }
    }
    if let Some(items) = schema.get("items") {
        check_input_properties(&format!("{path}[]"), items);
    }
    for keyword in ["allOf", "oneOf", "anyOf"] {
        if let Some(options) = schema[keyword].as_array() {
            for option in options {
                check_input_properties(path, option);
            }
        }
    }
}

#[test]
fn coordinator_and_worker_mcp_tools_have_rich_self_documenting_schemas_and_instructions()
-> Result<(), AppError> {
    let dir = tempdir()?;
    let orch = build_test_orchestrator(dir.path())?;

    let coord = CoordinatorMcpServer::new(Arc::clone(&orch));
    let coord_info = coord.get_info();
    let coord_instructions = coord_info.instructions.as_deref().unwrap_or("");
    assert!(
        coord_instructions.contains("Builder => Reviewer")
            && coord_instructions.contains("select_option"),
        "Coordinator ServerConfig.instructions must document workflows and interrupt safety rules"
    );

    let expected_coord_tools = [
        "create_work_item",
        "list_work_items",
        "get_work_item",
        "get_work_item_turn",
        "update_work_item",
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
