use super::*;
use crate::domain::agent::{AgentInfo, RolePreset, WorkspaceMode};
use crate::domain::interrupt::InterruptKind;
use crate::domain::task::TaskLifecycleStatus;
use crate::infra::sqlite_repo::SqliteStateRepository;
use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

#[derive(Default)]
struct RetryableSession {
    shutdown_started: Notify,
    finish_shutdown: Notify,
    attempted: AtomicBool,
}

#[async_trait]
impl WorkerSession for RetryableSession {
    fn acp_session_id(&self) -> &str {
        "test-session"
    }
    async fn prompt(&self, _: String) -> Result<PromptTurnResult, AppError> {
        Ok(PromptTurnResult {
            stop_reason: "end_turn".into(),
            assistant_text: String::new(),
        })
    }
    async fn cancel_turn(&self) -> Result<(), AppError> {
        Ok(())
    }
    async fn set_mode(&self, _: String) -> Result<(), AppError> {
        Ok(())
    }
    async fn set_config_option(&self, _: String, _: String) -> Result<(), AppError> {
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), AppError> {
        if self.attempted.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.shutdown_started.notify_one();
        self.finish_shutdown.notified().await;
        Err(AppError::Runtime("first shutdown failed".into()))
    }
}

async fn start_worker(
    dir: &std::path::Path,
    session: Arc<dyn WorkerSession>,
) -> Result<(Arc<WorkerRegistry>, AgentId), AppError> {
    let repo = SqliteStateRepository::open(&dir.join("state.db"))?;
    let registry = WorkerRegistry::new(Arc::new(repo));
    let id = AgentId::generate();
    let mut info = AgentInfo {
        id: id.clone(),
        name: "builder".into(),
        profile_id: "fixture".into(),
        role: RolePreset::Builder,
        group_id: None,
        worktree_of: None,
        workspace_mode: WorkspaceMode::Shared,
        workspace_owned: false,
        workspace_base: None,
        repo_root: dir.into(),
        cwd: dir.into(),
        worktree_branch: None,
        acp_session_id: None,
        selection: Default::default(),
        created_at_epoch_ms: now_epoch_ms(),
    };
    registry.record_spawning(&info)?;
    registry
        .publish(&mut info, None, WorkerToken::generate(), session)
        .await?;
    Ok((registry, id))
}

#[tokio::test]
async fn failed_shutdown_preserves_retry_after_concurrent_turn_completion() -> Result<(), AppError>
{
    let dir = tempfile::tempdir()?;
    let session = Arc::new(RetryableSession::default());
    let (registry, id) = start_worker(dir.path(), session.clone()).await?;
    let (task, handle) = registry.begin_turn(&id, "build", None)?;
    let kill = registry.kill(&id);
    tokio::pin!(kill);
    tokio::select! {
        result=&mut kill => return Err(AppError::Runtime(format!("shutdown finished early: {result:?}"))),
        ()=session.shutdown_started.notified()=>{}
    }
    registry.complete_turn(&id, &task, handle.prompt("build".into()).await)?;
    session.finish_shutdown.notify_one();
    assert!(kill.await.is_err());
    let inspection = registry.inspect(&id, 0, None, None)?;
    assert_eq!(inspection.agent.status(), AgentStatus::Failed);
    assert_eq!(inspection.tasks[0].status, TaskLifecycleStatus::Completed);
    registry.close_idle(&id).await?;
    assert!(matches!(
        registry.kill(&id).await,
        Err(AppError::Domain(DomainError::AgentNotFound(_)))
    ));
    Ok(())
}

#[tokio::test]
async fn dropping_a_question_restores_the_turn_and_removes_the_waiter() -> Result<(), AppError> {
    let dir = tempfile::tempdir()?;
    let (registry, id) = start_worker(dir.path(), Arc::new(RetryableSession::default())).await?;
    registry.begin_turn(&id, "build", None)?;
    let question = InterruptRecord {
        id: InterruptId::generate(),
        agent_id: id.clone(),
        kind: InterruptKind::WorkerQuestion {
            question: "Which file?".into(),
            choices: vec![],
            context: None,
        },
        created_at_epoch_ms: now_epoch_ms(),
        status: InterruptStatus::Pending,
        resolution: None,
    };
    {
        let wait = registry.wait_for_interrupt(&question);
        tokio::pin!(wait);
        tokio::select! {
            biased;
            result=&mut wait => return Err(AppError::Runtime(format!("question completed early: {result:?}"))),
            ()=std::future::ready(())=>{}
        }
        let paused = registry.inspect(&id, 0, None, None)?;
        assert_eq!(paused.agent.status(), AgentStatus::AwaitingInterrupt);
        assert_eq!(paused.tasks[0].status, TaskLifecycleStatus::InputRequired);
        assert_eq!(registry.pending_count(), 1);
    }
    let resumed = registry.inspect(&id, 0, None, None)?;
    assert_eq!(resumed.agent.status(), AgentStatus::RunningTurn);
    assert_eq!(resumed.tasks[0].status, TaskLifecycleStatus::Working);
    assert!(resumed.pending_interrupt.is_none());
    assert_eq!(registry.pending_count(), 0);
    assert!(matches!(
        registry.pending_interrupt(&question.id),
        Err(AppError::Domain(DomainError::InterruptAlreadySettled(_)))
    ));
    Ok(())
}
