use crate::app::orchestrator::{
    DispatchPromptItem, DispatchWaitMode, OrchestratorConfig, OrchestratorService,
    SpawnAgentRequest, SpawnResult, WakeCondition,
};
use crate::domain::agent::{AgentStatus, RolePreset, WorkspaceMode};
use crate::domain::interrupt::{
    InterruptKind, InterruptResolution, PermissionChoice, PermissionChoiceKind,
};
use crate::domain::task::TaskLifecycleStatus;
use crate::infra::git_worktree::GitWorkspaceManager;
use crate::infra::profile_catalog::StaticProfileCatalog;
use crate::infra::sqlite_repo::SqliteStateRepository;
use crate::ports::error::AppError;
use crate::ports::runtime::{
    AgentRuntime, IncomingPermissionRequest, PermissionOutcomeDecision, PromptTurnResult,
    RuntimeEventSink, SpawnSessionSpec, WorkerSession,
};
use crate::ports::workspace::MergeStrategy;
use async_trait::async_trait;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tokio::process::Command;

async fn init_temp_git_repo(repo_dir: &Path) -> Result<(), AppError> {
    tokio::fs::create_dir_all(repo_dir).await?;
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.name", "test"][..],
        &["config", "user.email", "test@localhost"][..],
    ] {
        let status = Command::new("git")
            .current_dir(repo_dir)
            .args(args)
            .status()
            .await?;
        assert!(status.success());
    }
    tokio::fs::write(repo_dir.join("lib.rs"), "pub fn v1() -> u32 { 1 }\n").await?;
    for args in [&["add", "."][..], &["commit", "-m", "initial"][..]] {
        let status = Command::new("git")
            .current_dir(repo_dir)
            .args(args)
            .status()
            .await?;
        assert!(status.success());
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Test Fake Runtime verifying Builder -> Reviewer + Sandbox Approval + Rollback
// ---------------------------------------------------------------------------

struct ScriptedFakeRuntime {
    fail_spawn_for_profile: Option<String>,
}

struct ScriptedSession {
    spec: SpawnSessionSpec,
    sink: Arc<dyn RuntimeEventSink>,
}

#[async_trait]
impl AgentRuntime for ScriptedFakeRuntime {
    async fn spawn_session(
        &self,
        spec: SpawnSessionSpec,
        sink: Arc<dyn RuntimeEventSink>,
    ) -> Result<Arc<dyn WorkerSession>, AppError> {
        if self.fail_spawn_for_profile.as_deref() == Some(spec.profile.id.as_str()) {
            return Err(AppError::Runtime("simulated ACP handshake failure".into()));
        }
        Ok(Arc::new(ScriptedSession { spec, sink }))
    }
}

#[async_trait]
impl WorkerSession for ScriptedSession {
    fn acp_session_id(&self) -> &str {
        "sess_fake_1"
    }

    async fn prompt(&self, prompt_text: String) -> Result<PromptTurnResult, AppError> {
        if prompt_text.contains("BUILD_FEATURE") {
            // Request sandbox approval for running `cargo test`.
            let decision = self
                .sink
                .on_permission_request(IncomingPermissionRequest {
                    agent_id: self.spec.agent_id.clone(),
                    tool_kind: "exec".into(),
                    title: "Run cargo test".into(),
                    target_paths: vec![],
                    command_line: Some("cargo test".into()),
                    options: vec![
                        PermissionChoice {
                            option_id: "allow-once".into(),
                            label: "Allow once".into(),
                            kind: PermissionChoiceKind::AllowOnce,
                        },
                        PermissionChoice {
                            option_id: "reject-once".into(),
                            label: "Reject".into(),
                            kind: PermissionChoiceKind::RejectOnce,
                        },
                    ],
                })
                .await;
            assert_eq!(
                decision,
                PermissionOutcomeDecision::SelectedOption {
                    option_id: "allow-once".into()
                }
            );

            tokio::fs::write(
                self.spec.cwd.join("lib.rs"),
                "pub fn v1() -> u32 { 1 }\npub fn v2() -> u32 { 2 }\n",
            )
            .await?;

            tokio::fs::write(
                self.spec.cwd.join("untracked.txt"),
                "newly introduced contents",
            )
            .await?;
            Ok(PromptTurnResult {
                stop_reason: "end_turn".into(),
                assistant_text: "Implemented v2 and ran tests.".into(),
            })
        } else {
            assert_eq!(prompt_text, "Review this change");
            assert!(
                tokio::fs::read_to_string(self.spec.cwd.join("lib.rs"))
                    .await?
                    .contains("pub fn v2()")
            );
            assert_eq!(
                tokio::fs::read_to_string(self.spec.cwd.join("untracked.txt")).await?,
                "newly introduced contents"
            );
            let decision = self
                .sink
                .on_permission_request(IncomingPermissionRequest {
                    agent_id: self.spec.agent_id.clone(),
                    tool_kind: "write".into(),
                    title: "Modify review target".into(),
                    target_paths: vec![self.spec.cwd.join("lib.rs")],
                    command_line: None,
                    options: vec![PermissionChoice {
                        option_id: "deny".into(),
                        label: "Deny".into(),
                        kind: PermissionChoiceKind::RejectOnce,
                    }],
                })
                .await;
            assert_eq!(
                decision,
                PermissionOutcomeDecision::SelectedOption {
                    option_id: "deny".into()
                }
            );
            Ok(PromptTurnResult {
                stop_reason: "end_turn".into(),
                assistant_text: "LGTM".into(),
            })
        }
    }

    async fn cancel_turn(&self) -> Result<(), AppError> {
        Ok(())
    }

    async fn set_mode(&self, _mode_id: String) -> Result<(), AppError> {
        Ok(())
    }

    async fn set_config_option(&self, _config_id: String, _value: String) -> Result<(), AppError> {
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), AppError> {
        Ok(())
    }
}

#[tokio::test]
async fn reviewer_reads_builders_worktree_and_only_owner_can_merge() -> Result<(), AppError> {
    let tmp = tempdir()?;
    let repo_root = tmp.path().join("project");
    let state_dir = tmp.path().join("state");
    init_temp_git_repo(&repo_root).await?;

    let repo = Arc::new(SqliteStateRepository::open(&state_dir.join("acpee.db"))?);
    let workspaces = Arc::new(GitWorkspaceManager::new(state_dir.clone()));
    let profiles = Arc::new(StaticProfileCatalog::with_builtins());
    let runtime = Arc::new(ScriptedFakeRuntime {
        fail_spawn_for_profile: Some("goose".into()),
    });

    let svc = OrchestratorService::new(
        OrchestratorConfig {
            daemon_base_url: "http://127.0.0.1:43170".into(),
            acpee_executable: std::env::current_exe()?,
        },
        runtime,
        workspaces,
        repo,
        profiles,
    );

    let spawn = |name: &str, profile: &str, role, owner: Option<crate::domain::ids::AgentId>| {
        SpawnAgentRequest {
            name: name.into(),
            profile: profile.into(),
            role,
            workspace_path: None,
            copy_ignored: None,
            workspace_mode: None,
            repo_root: owner.is_none().then(|| repo_root.clone()),
            worktree_of: owner,
            group_id: None,
            model: None,
            effort: None,
            system_prompt: None,
        }
    };
    let spawned = svc
        .workspaces
        .spawn_agents(vec![spawn("builder", "codex", RolePreset::Builder, None)])
        .await?;
    let [SpawnResult::Spawned(builder)] = spawned.as_slice() else {
        return Err(AppError::Runtime(format!("builder failed: {spawned:?}")));
    };
    let builder_id = builder.agent_id.clone();
    let builder_wt = builder.cwd.clone();
    let failed = svc
        .workspaces
        .spawn_agents(vec![spawn(
            "failed review",
            "goose",
            RolePreset::Reviewer,
            Some(builder_id.clone()),
        )])
        .await?;
    assert!(matches!(failed.as_slice(), [SpawnResult::Failed { .. }]));
    assert!(builder_wt.join("lib.rs").is_file());
    let reviewers = svc
        .workspaces
        .spawn_agents(vec![spawn(
            "reviewer",
            "claude",
            RolePreset::Reviewer,
            Some(builder_id.clone()),
        )])
        .await?;
    let [SpawnResult::Spawned(reviewer)] = reviewers.as_slice() else {
        return Err(AppError::Runtime(format!("reviewer failed: {reviewers:?}")));
    };
    let reviewer_id = reviewer.agent_id.clone();
    assert_eq!(reviewer.cwd, builder_wt);
    assert_ne!(builder_wt, repo_root);
    let board_id = svc
        .board
        .create_work_item("Ship v2", "Build, review and merge", &[])?
        .work_item_id;
    // 1. Dispatch Builder; it should pause on the harness’s `cargo test` request!
    let dispatched = svc
        .turns
        .dispatch_prompts(
            vec![DispatchPromptItem {
                work_item_id: Some(board_id.clone()),
                agent_id: builder_id.clone(),
                prompt: "BUILD_FEATURE".into(),
            }],
            DispatchWaitMode::UntilInterruptOrDone,
        )
        .await?;
    assert_eq!(dispatched[0].status, TaskLifecycleStatus::InputRequired);
    let intr = dispatched[0]
        .pending_interrupt
        .as_ref()
        .ok_or_else(|| AppError::Runtime("expected pending permission interrupt".into()))?;
    assert!(matches!(intr.kind, InterruptKind::PermissionRequest { .. }));

    let detail = svc.board.get_work_item(&board_id, &Default::default())?;
    assert_eq!(detail.pending_interrupts[0].id, intr.id);
    assert!(
        svc.board
            .update_work_item(
                &board_id,
                crate::domain::work_item::WorkItemChanges {
                    state: Some(crate::domain::work_item::WorkItemState::Done),
                    ..Default::default()
                }
            )
            .is_err()
    );
    assert_eq!(
        detail.item.active_agent_ids,
        std::slice::from_ref(&builder_id)
    );
    assert_eq!(dispatched[0].work_item_id.as_ref(), Some(&board_id));
    let inspection = svc.status.inspect_agent(&builder_id, 8, false).await?;
    assert_eq!(
        inspection
            .pending_interrupt
            .as_ref()
            .map(|pending| &pending.id),
        Some(&intr.id)
    );
    assert!(matches!(
        svc.workspaces
            .merge_worktree(&builder_id, MergeStrategy::MergeNoFf, true)
            .await,
        Err(AppError::Domain(
            crate::domain::error::DomainError::AgentBusy(_)
        ))
    ));
    // 2. Coordinator approves on the user's behalf via `resolve_interrupt`.
    svc.permissions
        .resolve_interrupt(&intr.id, InterruptResolution::AllowOnce)?;

    // 3. Await builder turn completion.
    let settled = svc
        .status
        .await_events(
            Some(vec![builder_id.clone()]),
            None,
            WakeCondition::InterruptOrAllDone,
            Duration::from_secs(5),
        )
        .await?;
    assert!(settled.pending_interrupts.is_empty());
    assert_eq!(settled.agents[0].agent.status(), AgentStatus::Idle);
    assert_eq!(settled.tasks[0].status, TaskLifecycleStatus::Completed);

    // The second harness reads the files in the original worktree.
    let review_tasks = svc
        .turns
        .dispatch_prompts(
            vec![DispatchPromptItem {
                work_item_id: Some(board_id.clone()),
                agent_id: reviewer_id.clone(),
                prompt: "Review this change".into(),
            }],
            DispatchWaitMode::UntilInterruptOrDone,
        )
        .await?;
    let review_request = review_tasks[0].pending_interrupt.as_ref().ok_or_else(|| {
        AppError::Runtime("reviewer write request must reach the coordinator".into())
    })?;
    svc.permissions.resolve_interrupt(
        &review_request.id,
        InterruptResolution::Reject { reason: None },
    )?;
    let settled = svc
        .status
        .await_events(
            Some(vec![reviewer_id.clone()]),
            None,
            WakeCondition::InterruptOrAllDone,
            Duration::from_secs(5),
        )
        .await?;
    assert_eq!(settled.tasks[0].status, TaskLifecycleStatus::Completed);
    let status = svc
        .status
        .snapshot(Some(std::slice::from_ref(&reviewer_id)), None)?;
    assert!(
        matches!(&status.tasks[0].detail, crate::domain::task::TaskDetail::Full {prompt_preview, ..} if prompt_preview == "Review this change")
    );
    assert_eq!(
        svc.status
            .inspect_agent(&reviewer_id, 0, false)
            .await?
            .tasks[0]
            .prompt,
        "Review this change"
    );
    assert!(
        svc.workspaces
            .start_merge(&reviewer_id, MergeStrategy::Discard, true, Some(&board_id))
            .await?
            .wait()
            .await
            .is_err()
    );
    // 5. Merge Builder's isolated worktree into `main` and clean up worktree + branch!
    let merged = svc
        .workspaces
        .start_merge(&builder_id, MergeStrategy::MergeNoFf, true, Some(&board_id))
        .await?
        .wait()
        .await?;
    assert!(merged.cleaned_up);
    let detail = svc.board.get_work_item(&board_id, &Default::default())?;
    assert_eq!(detail.turns.len(), 2);
    assert_eq!(
        svc.board
            .get_work_item_turn(&board_id, &detail.turns[1].task_id)?
            .cwd,
        builder_wt
    );
    assert_eq!(detail.turns[0].role, RolePreset::Reviewer);
    assert_eq!(detail.turns[0].status, TaskLifecycleStatus::Completed);
    assert_eq!(detail.merges.len(), 2);
    use crate::ports::work_items::MergeStatus;
    assert!(
        matches!(&detail.merges[1].status, MergeStatus::Failed {error} if error.contains("only the owner"))
    );
    assert!(
        matches!(&detail.merges[0].status, MergeStatus::Succeeded {outcome} if outcome.cleaned_up)
    );
    assert!(detail.item.ready());
    assert!(
        !builder_wt.exists(),
        "builder worktree must not leak after cleanup"
    );
    let main_lib = tokio::fs::read_to_string(repo_root.join("lib.rs")).await?;
    assert!(main_lib.contains("pub fn v2() -> u32 { 2 }"));
    assert_eq!(svc.permissions.pending_count(), 0);

    svc.turns.shutdown_all().await;
    Ok(())
}

#[tokio::test]
async fn failed_acp_spawn_rolls_back_git_worktree_leaving_zero_leaks() -> Result<(), AppError> {
    let tmp = tempdir()?;
    let repo_root = tmp.path().join("project");
    let state_dir = tmp.path().join("state");
    init_temp_git_repo(&repo_root).await?;

    let svc = OrchestratorService::new(
        OrchestratorConfig {
            daemon_base_url: "http://127.0.0.1:43170".into(),
            acpee_executable: std::env::current_exe()?,
        },
        Arc::new(ScriptedFakeRuntime {
            fail_spawn_for_profile: Some("codex".into()),
        }),
        Arc::new(GitWorkspaceManager::new(state_dir.clone())),
        Arc::new(SqliteStateRepository::open(&state_dir.join("acpee.db"))?),
        Arc::new(StaticProfileCatalog::with_builtins()),
    );

    let res = svc
        .workspaces
        .spawn_agents(vec![SpawnAgentRequest {
            name: "broken-builder".into(),
            profile: "codex".into(),
            role: RolePreset::Builder,
            workspace_path: None,
            copy_ignored: None,
            workspace_mode: Some(WorkspaceMode::GitWorktree),
            repo_root: Some(repo_root.clone()),
            worktree_of: None,
            group_id: None,
            model: None,
            effort: None,
            system_prompt: None,
        }])
        .await?;
    assert!(matches!(res.as_slice(), [SpawnResult::Failed { .. }]));

    let wt_list_out = Command::new("git")
        .current_dir(&repo_root)
        .args(["worktree", "list"])
        .output()
        .await?;
    let wt_list = String::from_utf8_lossy(&wt_list_out.stdout);
    assert_eq!(
        wt_list.lines().count(),
        1,
        "failed spawn must roll back created git worktree: {wt_list}"
    );
    Ok(())
}
