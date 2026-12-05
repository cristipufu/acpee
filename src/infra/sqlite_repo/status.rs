use crate::domain::interrupt::InterruptRecord;
use crate::domain::task::{PROMPT_PREVIEW_CHARS, TaskSummary};
use crate::ports::error::AppError;
use crate::ports::repository::StatusRecords;
use rusqlite::{Connection, OpenFlags, params};
use std::path::Path;

const PENDING: &str =
    "SELECT record_json FROM interrupts WHERE status = 'pending' ORDER BY created_at_ms ASC";

pub(super) fn records<T>(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<Vec<T>, AppError>
where
    crate::wire::JsonModel: for<'de> serde_with::DeserializeAs<'de, T>,
{
    let mut statement = conn.prepare(sql).map_err(storage)?;
    statement
        .query_map(params, |row| row.get::<_, String>(0))
        .map_err(storage)?
        .map(|row| {
            crate::wire::decode(&row.map_err(storage)?)
                .map_err(|error| AppError::Storage(error.to_string()))
        })
        .collect()
}

/// Short coordinator previews use the same precedence for live and archived turns.
pub(super) fn turn_preview_sql(record: &str, chars: &str) -> String {
    format!("substr(coalesce(json_extract({record},'$.error_message'),
        json_extract({record},'$.outcome.structured_report.summary'),
        json_extract({record},'$.outcome.assistant_text'), json_extract({record},'$.prompt'),''),1,{chars})")
}

fn storage(error: rusqlite::Error) -> AppError {
    AppError::Storage(error.to_string())
}

pub(super) fn pending(conn: &Connection) -> Result<Vec<InterruptRecord>, AppError> {
    records(conn, PENDING, [])
}

pub(super) fn task_summaries(
    conn: &Connection,
    since_seq: Option<u64>,
    all: bool,
) -> Result<Vec<TaskSummary>, AppError> {
    let selection = if all {
        ""
    } else {
        "WHERE status IN ('working','input_required')"
    };
    let sql = format!("SELECT CASE WHEN ?2 IS NOT NULL AND status IN ('completed','cancelled','failed')
                    AND coalesce(json_extract(record_json, '$.settled_seq'), 0) <= ?2
                THEN json_object('id', id, 'agent_id', agent_id, 'status', status,
                    'work_item_id', json_extract(record_json, '$.work_item_id'), 'outcome_chars', coalesce(length(json_extract(record_json, '$.outcome')),0))
                ELSE json_set(json_remove(record_json, '$.prompt', '$.settled_seq'), '$.prompt_preview',
                    substr(json_extract(record_json, '$.prompt'), 1, ?1))
                END FROM tasks {selection} ORDER BY updated_at_ms DESC");
    records(
        conn,
        &sql,
        params![
            PROMPT_PREVIEW_CHARS,
            since_seq.map(|s| i64::try_from(s).unwrap_or(i64::MAX))
        ],
    )
}

pub(super) fn read(path: &Path, all: bool) -> Result<StatusRecords, AppError> {
    // A separate WAL reader sees a committed snapshot even while the daemon is
    // writing or another client is reading the full task history.
    let mut reader =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(storage)?;
    let snapshot = reader.transaction().map_err(storage)?;
    let agents = if all {
        "SELECT record_json FROM agents ORDER BY created_at_ms ASC"
    } else {
        "SELECT record_json FROM agents WHERE status <> 'terminated' ORDER BY created_at_ms ASC"
    };
    let (agent_count, task_count) = snapshot
        .query_row("SELECT agents, tasks FROM status_counts", [], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(storage)?;
    Ok(StatusRecords {
        agents: records(&snapshot, agents, [])?,
        tasks: task_summaries(&snapshot, None, all)?,
        pending_interrupts: pending(&snapshot)?,
        agent_count: usize::try_from(agent_count).map_err(|e| AppError::Storage(e.to_string()))?,
        task_count: usize::try_from(task_count).map_err(|e| AppError::Storage(e.to_string()))?,
    })
}
