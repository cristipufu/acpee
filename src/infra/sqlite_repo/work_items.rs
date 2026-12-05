use super::{SqliteStateRepository, status::records};
use crate::domain::{
    error::DomainError,
    ids::{AgentId, TaskId, WorkItemId},
    work_item::*,
};
use crate::ports::{
    error::AppError,
    work_items::*,
    workspace::{MergeStrategy, WorkspaceMergeOutcome},
};
use crate::wire::{decode, encode};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

fn before_position(
    conn: &Connection,
    sql: &str,
    values: impl rusqlite::Params,
) -> Result<i64, AppError> {
    conn.query_row(sql, values, |row| row.get(0))
        .optional()?
        .ok_or_else(|| {
            DomainError::InvalidInput("unknown page cursor for this collection".into()).into()
        })
}

fn next_before<T, I: Clone>(rows: &mut Vec<T>, limit: usize, id: impl Fn(&T) -> &I) -> Option<I> {
    if rows.len() <= limit {
        return None;
    }
    rows.truncate(limit);
    rows.last().map(|row| id(row).clone())
}

fn merge_attempt(conn: &Connection, task: &TaskId) -> Result<Option<WorkItemMerge>, AppError> {
    let json: Option<String> = conn
        .query_row(
            "SELECT record_json FROM work_item_merge_history WHERE task_id=?1",
            [task.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    json.map(|s| decode(&s).map_err(|error| AppError::Storage(error.to_string())))
        .transpose()
}

fn summary(conn: &Connection, id: &WorkItemId) -> Result<WorkItemSummary, AppError> {
    let raw: String = conn
        .query_row(
            "SELECT summary FROM work_item_summaries WHERE id=?1",
            [id.as_str()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| DomainError::InvalidInput(format!("unknown work item {id}")))?;
    decode(&raw).map_err(|e| AppError::Storage(e.to_string()))
}

fn replace_dependencies(
    tx: &Transaction<'_>,
    id: &WorkItemId,
    dependencies: &[WorkItemId],
) -> Result<(), AppError> {
    tx.execute(
        "DELETE FROM work_item_dependencies WHERE item=?1",
        [id.as_str()],
    )?;
    for dependency in dependencies {
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM work_items WHERE id=?1)",
            [dependency.as_str()],
            |r| r.get(0),
        )?;
        if !exists {
            return Err(
                DomainError::InvalidInput(format!("unknown dependency {dependency}")).into(),
            );
        }
        tx.execute(
            "INSERT OR IGNORE INTO work_item_dependencies VALUES (?1,?2)",
            [id.as_str(), dependency.as_str()],
        )?;
    }
    let cycle: bool = tx.query_row(
        "WITH RECURSIVE ancestors(id) AS (
        SELECT dependency FROM work_item_dependencies WHERE item=?1 UNION
        SELECT dependency FROM work_item_dependencies JOIN ancestors ON item=ancestors.id)
        SELECT EXISTS(SELECT 1 FROM ancestors WHERE id=?1)",
        [id.as_str()],
        |r| r.get(0),
    )?;
    if cycle {
        return Err(
            DomainError::InvalidInput("work item dependencies must be acyclic".into()).into(),
        );
    }
    Ok(())
}

pub(super) fn link_turn(
    conn: &Connection,
    item: &WorkItemId,
    task: &crate::domain::task::TaskRecord,
) -> Result<(), AppError> {
    let linked: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_item_turns WHERE task_id=?1)",
        [task.id.as_str()],
        |r| r.get(0),
    )?;
    if linked {
        return Ok(());
    }
    summary(conn, item)?.check_start()?;
    conn.execute(
        "INSERT INTO work_item_turns(task_id,item,agent_id,name,role,cwd,worktree_branch)
         SELECT ?1, ?2, id, json_extract(record_json,'$.name'), json_extract(record_json,'$.role'),
                json_extract(record_json,'$.cwd'), json_extract(record_json,'$.worktree_branch')
         FROM agents WHERE id=?3",
        params![task.id.as_str(), item.as_str(), task.agent_id.as_str()],
    )?;
    Ok(())
}

impl WorkItemRepository for SqliteStateRepository {
    fn create_work_item(
        &self,
        title: &str,
        description: &str,
        depends_on: &[WorkItemId],
    ) -> Result<WorkItemSummary, AppError> {
        validate_title(title)?;
        let id = WorkItemId::generate();
        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO work_items(id,title,description,state) VALUES (?1,?2,?3,'open')",
            params![id.as_str(), title.trim(), description],
        )?;
        replace_dependencies(&tx, &id, depends_on)?;
        let row = summary(&tx, &id)?;
        tx.commit()?;
        Ok(row)
    }

    fn list_work_items(
        &self,
        state: WorkItemState,
        ready_only: bool,
        before: Option<&WorkItemId>,
    ) -> Result<WorkItemPage, AppError> {
        let conn = self.lock_conn();
        let before = before
            .map(|id| {
                before_position(
                    &conn,
                    "SELECT rowid FROM work_items WHERE id=?1",
                    [id.as_str()],
                )
            })
            .transpose()?
            .unwrap_or(i64::MAX);
        let mut items: Vec<WorkItemSummary> = records(&conn,
            "SELECT s.summary FROM work_items w JOIN work_item_summaries s ON s.id=w.id
             WHERE w.state=?1 AND w.rowid<?2 AND (NOT ?3 OR
               (w.state='open' AND json_array_length(s.summary,'$.unmet_dependencies')=0
                AND json_array_length(s.summary,'$.active_agent_ids')=0 AND NOT json_extract(s.summary,'$.merge_in_progress')))
             ORDER BY w.rowid DESC LIMIT ?4",
            params![state.as_str(), before, ready_only, (BOARD_PAGE_SIZE + 1) as i64])?;
        let next_before = next_before(&mut items, BOARD_PAGE_SIZE, |row| &row.work_item_id);
        Ok(WorkItemPage { items, next_before })
    }

    fn update_work_item(
        &self,
        id: &WorkItemId,
        changes: WorkItemChanges,
    ) -> Result<WorkItemSummary, AppError> {
        if let Some(title) = &changes.title {
            validate_title(title)?;
        }
        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;
        summary(&tx, id)?.check_update(&changes)?;
        if let Some(deps) = &changes.depends_on {
            replace_dependencies(&tx, id, deps)?;
        }
        if changes.state == Some(WorkItemState::Done) {
            summary(&tx, id)?.check_start()?;
        }
        tx.execute(
            "UPDATE work_items SET title=coalesce(?2,title), description=coalesce(?3,description),
            state=coalesce(?4,state),resolution=coalesce(?5,resolution) WHERE id=?1",
            params![
                id.as_str(),
                changes.title.as_deref().map(str::trim),
                changes.description,
                changes.state.map(WorkItemState::as_str),
                changes.resolution
            ],
        )?;
        let row = summary(&tx, id)?;
        tx.commit()?;
        Ok(row)
    }

    fn get_work_item(
        &self,
        id: &WorkItemId,
        position: &HistoryPosition,
    ) -> Result<WorkItemDetail, AppError> {
        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;
        let item = summary(&tx, id)?;
        let key = [id.as_str()];
        let (description, resolution) = tx.query_row(
            "SELECT description,resolution FROM work_items WHERE id=?1",
            key,
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let before = position
            .turns_before
            .as_ref()
            .map(|task| {
                before_position(
                    &tx,
                    "SELECT rowid FROM work_item_turns WHERE task_id=?1 AND item=?2",
                    params![task.as_str(), id.as_str()],
                )
            })
            .transpose()?
            .unwrap_or(i64::MAX);
        let preview = super::status::turn_preview_sql("task", "?4");
        let mut turns: Vec<TurnPreview> = records(&tx,
            &format!("SELECT json_object('task_id',task_id,'agent_id',agent_id,'name',name,'role',role,
                       'status',json_extract(task,'$.status'),'verdict',json_extract(task,'$.outcome.structured_report.verdict'),
                       'summary',{preview})
             FROM (SELECT l.task_id,l.agent_id,l.name,l.role,coalesce(t.record_json,l.archived_task) AS task
                   FROM work_item_turns l LEFT JOIN tasks t ON t.id=l.task_id
                   WHERE l.item=?1 AND l.rowid<?2 ORDER BY l.rowid DESC LIMIT ?3)"),
            params![id.as_str(),before,(ITEM_HISTORY_PAGE_SIZE+1) as i64,SUMMARY_CHARS as i64])?;
        let next_turns_before =
            next_before(&mut turns, ITEM_HISTORY_PAGE_SIZE, |turn| &turn.task_id);
        let pending_interrupts = records(
            &tx,
            "SELECT i.record_json FROM interrupts i JOIN tasks t ON t.agent_id = i.agent_id
             JOIN work_item_turns l ON l.task_id = t.id
             WHERE l.item = ?1 AND i.status = 'pending' AND t.status = 'input_required'
             ORDER BY i.created_at_ms",
            key,
        )?;
        let before = position
            .merges_before
            .as_ref()
            .map(|task| {
                before_position(
                    &tx,
                    "SELECT rowid FROM work_item_merges WHERE task_id=?1 AND item=?2",
                    params![task.as_str(), id.as_str()],
                )
            })
            .transpose()?
            .unwrap_or(i64::MAX);
        let mut merges: Vec<WorkItemMerge> = records(
            &tx,
            "SELECT record_json FROM work_item_merge_history WHERE item=?1 AND ordinal<?2 ORDER BY ordinal DESC LIMIT ?3",
            params![id.as_str(), before, (ITEM_HISTORY_PAGE_SIZE + 1) as i64],
        )?;
        let next_merges_before = next_before(&mut merges, ITEM_HISTORY_PAGE_SIZE, |attempt| {
            &attempt.task_id
        });
        Ok(WorkItemDetail {
            item,
            description,
            resolution,
            turns,
            next_turns_before,
            next_merges_before,
            pending_interrupts,
            merges,
        })
    }

    fn get_work_item_turn(&self, id: &WorkItemId, task: &TaskId) -> Result<WorkItemTurn, AppError> {
        let raw: String = self.lock_conn().query_row(
            "SELECT json_object('name',l.name,'role',l.role,'cwd',l.cwd,'worktree_branch',l.worktree_branch,
             'task',json(coalesce(t.record_json,l.archived_task))) FROM work_item_turns l
             LEFT JOIN tasks t ON t.id=l.task_id WHERE l.task_id=?1 AND l.item=?2",
            params![task.as_str(),id.as_str()], |row| row.get(0)).optional()?
            .ok_or_else(|| DomainError::InvalidInput(format!("no turn {task} on {id}")))?;
        decode(&raw).map_err(|error| AppError::Storage(error.to_string()))
    }

    fn begin_work_item_merge(
        &self,
        id: &WorkItemId,
        agent: &AgentId,
        strategy: MergeStrategy,
    ) -> Result<WorkItemMerge, AppError> {
        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;
        let item = summary(&tx, id)?;
        item.check_start()?;
        if !item.active_agent_ids.is_empty() {
            return Err(DomainError::InvalidInput(
                "wait for linked turns to settle before merging".into(),
            )
            .into());
        }
        let linked: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM work_item_turns WHERE item=?1 AND agent_id=?2)",
            params![id.as_str(), agent.as_str()],
            |row| row.get(0),
        )?;
        if !linked {
            return Err(
                DomainError::InvalidInput(format!("agent {agent} has no turn on {id}")).into(),
            );
        }
        let strategy = serde_json::to_string(&encode(&strategy))
            .map_err(|e| AppError::Storage(e.to_string()))?;
        let task = TaskId::generate();
        tx.execute(
            "INSERT INTO work_item_merges(task_id,item,agent_id,strategy,status) VALUES (?1,?2,?3,?4,'pending')",
            params![task.as_str(), id.as_str(), agent.as_str(), strategy],
        )?;
        let attempt = merge_attempt(&tx, &task)?
            .ok_or_else(|| AppError::Storage("missing new merge attempt".into()))?;
        tx.commit()?;
        Ok(attempt)
    }

    fn get_merge_attempt(&self, task: &TaskId) -> Result<Option<WorkItemMerge>, AppError> {
        merge_attempt(&self.lock_conn(), task)
    }

    fn finish_work_item_merge(
        &self,
        attempt: &TaskId,
        result: Result<&WorkspaceMergeOutcome, &AppError>,
    ) -> Result<(), AppError> {
        let (status, outcome, error) = match result {
            Ok(outcome) => (
                "succeeded",
                Some(
                    serde_json::to_string(&encode(outcome))
                        .map_err(|e| AppError::Storage(e.to_string()))?,
                ),
                None,
            ),
            Err(error) => ("failed", None, Some(error.to_string())),
        };
        let count = self.lock_conn().execute(
            "UPDATE work_item_merges SET status=?2, outcome=?3, error=?4,
             updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE task_id=?1 AND status='pending'",
            params![attempt.as_str(), status, outcome, error],
        )?;
        if count != 1 {
            return Err(AppError::Storage(
                "linked merge attempt is no longer pending".into(),
            ));
        }
        Ok(())
    }
}
