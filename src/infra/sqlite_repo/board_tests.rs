use super::SqliteStateRepository;
use crate::domain::{
    agent::{AgentInfo, AgentRecord, AgentStatus, RolePreset, WorkspaceMode},
    ids::{AgentId, TaskId, WorkItemId},
    task::{TaskLifecycleStatus, TaskRecord},
    work_item::{WorkItemChanges, WorkItemState},
};
use crate::ports::{
    activity_feed::ActivityFeed,
    error::AppError,
    repository::StateRepository,
    work_items::{MergeStatus, WorkItemRepository},
    workspace::MergeStrategy,
};
use std::sync::{Arc, Barrier};

fn completed_turn(item: WorkItemId, root: &std::path::Path) -> (AgentRecord, TaskRecord) {
    let agent = AgentId::generate();
    let turn = TaskRecord {
        id: TaskId::generate(),
        agent_id: agent.clone(),
        work_item_id: Some(item),
        prompt: "Review".into(),
        status: TaskLifecycleStatus::Completed,
        settled_seq: None,
        outcome: None,
        error_message: None,
        created_at_epoch_ms: 1,
        updated_at_epoch_ms: 2,
    };
    let info = AgentInfo {
        id: agent,
        name: "Reviewer".into(),
        profile_id: "grok".into(),
        role: RolePreset::Reviewer,
        group_id: None,
        worktree_of: None,
        workspace_mode: WorkspaceMode::Shared,
        workspace_owned: false,
        workspace_base: None,
        repo_root: root.into(),
        cwd: root.into(),
        worktree_branch: None,
        acp_session_id: None,
        selection: Default::default(),
        created_at_epoch_ms: 1,
    };
    (AgentRecord::from_state(info, AgentStatus::Idle), turn)
}

#[test]
fn journal_excludes_concurrent_merges_and_recovers_after_restart() -> Result<(), AppError> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let repo = Arc::new(SqliteStateRepository::open(&path)?);
    let id = repo.create_work_item("Review", "", &[])?.work_item_id;
    let (agent, task) = completed_turn(id.clone(), dir.path());
    repo.save_turn_state(&agent, &task, None)?;
    let gate = Barrier::new(2);
    let merge = || {
        gate.wait();
        repo.begin_work_item_merge(&id, &agent.info.id, MergeStrategy::MergeNoFf)
    };
    let (left, right) = std::thread::scope(|scope| {
        let first = scope.spawn(merge);
        (merge(), first.join())
    });
    let right = right.map_err(|_| AppError::Runtime("merge contender panicked".into()))?;
    assert_ne!(left.is_ok(), right.is_ok());
    let attempt = left.or(right)?;
    let close = || WorkItemChanges {
        state: Some(WorkItemState::Done),
        ..Default::default()
    };
    assert!(repo.update_work_item(&id, close()).is_err());
    assert_eq!(repo.prune_terminal_tasks_before(3)?, 1);
    repo.forget_agent(&agent.info.id)?;
    drop(repo);

    let reopened = SqliteStateRepository::open(&path)?;
    reopened.reconcile_after_crash(10)?;
    let detail = reopened.get_work_item(&id, &Default::default())?;
    assert_eq!(detail.turns[0].task_id, task.id);
    assert_eq!(detail.turns[0].name, "Reviewer");
    assert!(
        matches!(&detail.merges[0].status,MergeStatus::Interrupted {error} if error.contains("inspect repository"))
    );
    assert_eq!(attempt.task_id, detail.merges[0].task_id);
    assert!(
        reopened
            .finish_work_item_merge(
                &attempt.task_id,
                Err(&AppError::Runtime("late completion".into()))
            )
            .is_err()
    );
    assert_eq!(
        reopened.update_work_item(&id, close())?.state,
        WorkItemState::Done
    );
    Ok(())
}

#[test]
fn replay_reports_retention_and_age_gaps_and_keeps_stable_ids() -> Result<(), AppError> {
    let dir = tempfile::tempdir()?;
    let repo = SqliteStateRepository::open(&dir.path().join("db"))?;
    let before = repo.poll_changes(None, None, 1)?.cursor;
    repo.lock_conn().execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<4100)
        INSERT INTO activity_events(at_ms,kind,status) SELECT i,'turn.changed','completed' FROM n",
    )?;
    let page = repo.poll_changes(Some(&before), None, 2)?;
    assert!(page.truncated && page.has_more);
    assert_eq!(page.changes.len(), 2);
    let next = repo.poll_changes(Some(&page.cursor), None, 1)?;
    assert!(!next.truncated && next.has_more);
    assert_ne!(page.changes[1].id, next.changes[0].id);
    assert_eq!(
        repo.poll_changes(Some("foreign.cursor"), None, 2)?.cursor,
        page.cursor
    );
    let recent = repo.poll_changes(Some(&page.cursor), Some(1000), 4)?;
    assert!(recent.truncated && recent.changes.is_empty() && !recent.has_more);
    assert_eq!(recent.cursor, repo.poll_changes(None, None, 1)?.cursor);
    Ok(())
}

#[test]
fn board_pages_only_open_ready_assignments_and_keeps_stable_cursors() -> Result<(), AppError> {
    let dir = tempfile::tempdir()?;
    let repo = SqliteStateRepository::open(&dir.path().join("db"))?;
    let first = repo
        .create_work_item("Oldest ready assignment", "", &[])?
        .work_item_id;
    for _ in 0..30 {
        repo.create_work_item("Blocked", "", std::slice::from_ref(&first))?;
    }
    let finished = repo.create_work_item("Finished", "", &[])?.work_item_id;
    repo.update_work_item(
        &finished,
        WorkItemChanges {
            state: Some(WorkItemState::Done),
            ..Default::default()
        },
    )?;
    let open = repo.list_work_items(WorkItemState::Open, false, None)?;
    assert_eq!(open.items.len(), 25);
    assert!(open.next_before.is_some());
    repo.create_work_item("Just arrived", "", &[])?;
    let older = repo.list_work_items(WorkItemState::Open, false, open.next_before.as_ref())?;
    assert_eq!(older.items.len(), 6);
    assert_eq!(older.items[5].work_item_id, first);
    assert!(older.next_before.is_none());
    let ready = repo.list_work_items(WorkItemState::Open, true, None)?;
    assert_eq!(ready.items.len(), 2);
    assert_eq!(ready.items[1].work_item_id, first);
    assert_eq!(
        repo.list_work_items(WorkItemState::Done, false, None)?
            .items[0]
            .work_item_id,
        finished
    );
    Ok(())
}

#[test]
fn long_running_reviews_page_without_losing_verdicts_findings_or_new_completions()
-> Result<(), AppError> {
    use crate::domain::{
        agent::{ReviewVerdict, StructuredReport},
        ids::GroupId,
        task::{TaskDetail, TurnOutcome},
    };
    use crate::ports::{repository::WaitScope, work_items::HistoryPosition};
    let dir = tempfile::tempdir()?;
    let repo = SqliteStateRepository::open(&dir.path().join("db"))?;
    let item = repo
        .create_work_item("Review the migration", "", &[])?
        .work_item_id;
    let (mut reviewer, mut task) = completed_turn(item.clone(), dir.path());
    let group = GroupId::from_raw("release");
    reviewer.info.group_id = Some(group.clone());
    let report = "修正".repeat(300);
    task.outcome = Some(TurnOutcome {
        stop_reason: "end_turn".into(),
        assistant_text: "review complete".into(),
        structured_report: Some(StructuredReport {
            verdict: Some(ReviewVerdict::ChangesRequested),
            summary: report.clone(),
            findings: vec![],
            metadata: None,
        }),
    });
    // Real turn rows spread over two weeks. Each simulated completion is 5 minutes apart.
    let mut ids = Vec::new();
    for seq in 1..=4_000 {
        task.id = TaskId::generate();
        task.settled_seq = Some(seq);
        task.updated_at_epoch_ms = seq as i64 * 300_000;
        repo.save_turn_state(&reviewer, &task, None)?;
        ids.push(task.id.clone());
    }
    let scope = WaitScope {
        agents: None,
        group: Some(&group),
    };
    let other = GroupId::from_raw("unrelated");
    let other_scope = WaitScope {
        agents: None,
        group: Some(&other),
    };
    assert!(
        repo.wait_page(&other_scope, 0, 4_000, &[])?
            .tasks
            .is_empty()
    );
    let mut after = 3940;
    let mut unread = std::collections::BTreeSet::new();
    for expected in [25, 25, 10] {
        let page = repo.wait_page(&scope, after, 4_000, &[])?;
        assert_eq!(page.tasks.len(), expected);
        assert_eq!(page.has_more, expected == 25);
        assert_eq!(page.agents.len(), 1);
        for row in page.tasks {
            assert!(
                matches!(row.detail, TaskDetail::Brief { summary, verdict: Some(ReviewVerdict::ChangesRequested) } if summary.chars().count()==240)
            );
            assert!(unread.insert(row.id));
        }
        after = page.seq;
    }
    assert!(ids[3940..].iter().all(|id| unread.contains(id)));
    let quiet = repo.wait_page(&scope, after, 4_000, &[])?;
    assert!(quiet.tasks.is_empty() && quiet.agents.is_empty() && !quiet.history_pruned);
    let latest = repo.get_work_item(&item, &HistoryPosition::default())?;
    assert_eq!(latest.turns.len(), 8);
    assert_eq!(latest.turns[0].task_id, ids[3999]);
    assert_eq!(latest.turns[0].summary.chars().count(), 240);
    let previous = repo.get_work_item(
        &item,
        &HistoryPosition {
            turns_before: latest.next_turns_before,
            merges_before: None,
        },
    )?;
    assert_eq!(previous.turns[0].task_id, ids[3991]);
    assert_eq!(
        repo.prune_terminal_tasks_before(task.updated_at_epoch_ms + 1)?,
        4_000
    );
    assert!(repo.wait_page(&scope, 3940, 4_000, &[])?.history_pruned);
    let archive = repo.get_work_item_turn(&item, &ids[0])?;
    assert_eq!(
        archive
            .task
            .outcome
            .and_then(|outcome| outcome.structured_report)
            .map(|report| report.summary),
        Some(report)
    );
    Ok(())
}
