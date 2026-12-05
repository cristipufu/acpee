//! Durable transitions and read models for the worker registry. These functions
//! operate on records without access to live sessions or registry locks.
use super::now_epoch_ms;
use crate::app::commands::DispatchedTaskSummary;
use crate::app::views::{ActivityPreview, AgentCard, AwaitEventsSnapshot};
use crate::domain::agent::{AgentRecord, AgentStatus, StructuredReport};
use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, GroupId, TaskId};
use crate::domain::interrupt::{InterruptRecord, InterruptStatus};
use crate::domain::task::{TaskLifecycleStatus, TaskRecord, TurnOutcome};
use crate::ports::error::AppError;
use crate::ports::repository::StateRepository;
use crate::ports::runtime::PromptTurnResult;
use std::collections::{HashMap, HashSet};

pub(super) fn working_task(
    id: &AgentId,
    prompt: &str,
    work_item_id: Option<crate::domain::ids::WorkItemId>,
) -> TaskRecord {
    let now = now_epoch_ms();
    TaskRecord {
        work_item_id,
        settled_seq: None,
        id: TaskId::generate(),
        agent_id: id.clone(),
        status: TaskLifecycleStatus::Working,
        prompt: prompt.to_owned(),
        outcome: None,
        error_message: None,
        created_at_epoch_ms: now,
        updated_at_epoch_ms: now,
    }
}

pub(super) fn finish_task(
    repo: &dyn StateRepository,
    task_id: &TaskId,
    result: Result<PromptTurnResult, AppError>,
    report: Option<StructuredReport>,
) -> Result<(TaskRecord, AgentStatus), AppError> {
    let mut task = repo
        .get_task(task_id)?
        .ok_or_else(|| DomainError::TaskNotFound(task_id.clone()))?;
    task.updated_at_epoch_ms = now_epoch_ms();
    let next = match result {
        Ok(turn) => {
            let status = if turn.stop_reason == "cancelled" {
                TaskLifecycleStatus::Cancelled
            } else {
                TaskLifecycleStatus::Completed
            };
            task.status = task.status.transition_to(status)?;
            task.outcome = Some(TurnOutcome {
                stop_reason: turn.stop_reason,
                assistant_text: turn.assistant_text,
                structured_report: report,
            });
            AgentStatus::Idle
        }
        Err(error) => {
            task.status = task.status.transition_to(TaskLifecycleStatus::Failed)?;
            task.error_message = Some(error.to_string());
            AgentStatus::Failed
        }
    };
    Ok((task, next))
}

pub(super) fn save_turn(
    repo: &dyn StateRepository,
    agent: &mut AgentRecord,
    status: AgentStatus,
    task: &TaskRecord,
    interrupt: Option<&InterruptRecord>,
) -> Result<(), AppError> {
    let mut next = agent.clone();
    next.transition_to(status)?;
    repo.save_turn_state(&next, task, interrupt)?;
    *agent = next;
    Ok(())
}

pub(super) fn save_interrupt(
    repo: &dyn StateRepository,
    agent: &mut AgentRecord,
    task_id: &TaskId,
    interrupt: &InterruptRecord,
) -> Result<(), AppError> {
    let mut task = repo
        .get_task(task_id)?
        .ok_or_else(|| DomainError::TaskNotFound(task_id.clone()))?;
    let waiting = interrupt.status == InterruptStatus::Pending
        || repo
            .list_pending_interrupts()?
            .iter()
            .any(|other| other.agent_id == interrupt.agent_id && other.id != interrupt.id);
    let (agent_status, task_status) = if waiting {
        (
            AgentStatus::AwaitingInterrupt,
            TaskLifecycleStatus::InputRequired,
        )
    } else {
        (AgentStatus::RunningTurn, TaskLifecycleStatus::Working)
    };
    task.status = task.status.transition_to(task_status)?;
    task.updated_at_epoch_ms = now_epoch_ms();
    save_turn(repo, agent, agent_status, &task, Some(interrupt))
}

pub(super) fn dispatched_tasks(
    repo: &dyn StateRepository,
    ids: Vec<TaskId>,
    wait_seq: u64,
) -> Result<Vec<DispatchedTaskSummary>, AppError> {
    let pending: HashMap<_, _> = repo
        .list_pending_interrupts()?
        .into_iter()
        .map(|interrupt| (interrupt.agent_id.clone(), interrupt))
        .collect();
    ids.into_iter()
        .map(|id| {
            let task = repo.get_task(&id)?.ok_or(DomainError::TaskNotFound(id))?;
            let pending_interrupt = pending.get(&task.agent_id).cloned();
            Ok(DispatchedTaskSummary {
                wait_seq,
                task_id: task.id,
                work_item_id: task.work_item_id,
                agent_id: task.agent_id,
                status: task.status,
                outcome: task.outcome,
                pending_interrupt,
            })
        })
        .collect()
}

pub(super) fn snapshot(
    repo: &dyn StateRepository,
    seq: u64,
    since_seq: Option<u64>,
    ids: Option<&[AgentId]>,
    group: Option<&GroupId>,
    activity: impl Fn(&AgentId) -> ActivityPreview,
) -> Result<AwaitEventsSnapshot, AppError> {
    let records: Vec<_> = repo
        .list_agents()?
        .into_iter()
        .filter(|a| {
            ids.is_none_or(|ids| ids.contains(&a.info.id))
                && group.is_none_or(|g| a.info.group_id.as_ref() == Some(g))
        })
        .collect();
    let watched: HashSet<_> = records.iter().map(|a| &a.info.id).collect();
    let tasks = repo
        .list_task_summaries(since_seq)?
        .into_iter()
        .filter(|t| watched.contains(&t.agent_id))
        .collect();
    let pending_interrupts: Vec<_> = repo
        .list_pending_interrupts()?
        .into_iter()
        .filter(|i| watched.contains(&i.agent_id))
        .collect();
    Ok(cards(seq, records, tasks, pending_interrupts, activity))
}

pub(super) fn cards(
    seq: u64,
    records: Vec<AgentRecord>,
    tasks: Vec<crate::domain::task::TaskSummary>,
    pending_interrupts: Vec<InterruptRecord>,
    activity: impl Fn(&AgentId) -> ActivityPreview,
) -> AwaitEventsSnapshot {
    let by_agent: HashMap<_, _> = pending_interrupts
        .iter()
        .rev()
        .map(|interrupt| (&interrupt.agent_id, interrupt))
        .collect();
    let agents = records
        .into_iter()
        .map(|agent| AgentCard {
            activity: activity(&agent.info.id),
            pending_interrupt: by_agent.get(&agent.info.id).map(|i| (*i).clone()),
            agent,
        })
        .collect();
    AwaitEventsSnapshot {
        seq,
        timed_out: false,
        has_more: false,
        resync_required: false,
        agents,
        tasks,
        pending_interrupts,
    }
}
