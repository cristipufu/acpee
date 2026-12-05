use super::status::records;
use crate::domain::ids::AgentId;
use crate::ports::{
    error::AppError,
    repository::{WaitPage, WaitScope},
    work_items::SUMMARY_CHARS,
};
use rusqlite::{Connection, named_params};
use serde::Serialize;

const COMPLETIONS_PER_PAGE: usize = 25;
const SCOPE: &str = "WITH watched AS (
    SELECT id FROM agents WHERE (:ids IS NULL OR id IN (SELECT value FROM json_each(:ids)))
    AND (:group_id IS NULL OR json_extract(record_json,'$.group_id')=:group_id))";
const SETTLED: &str = "status IN ('completed','cancelled','failed')
    AND json_extract(record_json,'$.settled_seq') > :after AND json_extract(record_json,'$.settled_seq') <= :head";
const ACTIVE: &str = "status IN ('working','input_required')";

fn json(value: impl Serialize) -> Result<String, AppError> {
    serde_json::to_string(&value).map_err(|e| AppError::Storage(e.to_string()))
}

pub(super) fn read(
    conn: &Connection,
    scope: &WaitScope<'_>,
    after: u64,
    head: u64,
    changed: &[(AgentId, u64)],
) -> Result<WaitPage, AppError> {
    // The clock is based on epoch microseconds, in SQLite's signed integer range.
    let after = i64::try_from(after).map_err(|e| AppError::Storage(e.to_string()))?;
    let head = i64::try_from(head).map_err(|e| AppError::Storage(e.to_string()))?;
    let ids = scope
        .agents
        .map(|ids| json(ids.iter().map(AgentId::as_str).collect::<Vec<_>>()))
        .transpose()?;
    let group = scope.group.map(|id| id.as_str());
    // Look ahead by settlement sequence before reading any prompt or report.
    // A restart may settle multiple turns at the same sequence: deliver ties together.
    let mut query = conn.prepare(&format!(
        "{SCOPE} SELECT DISTINCT json_extract(record_json,'$.settled_seq') FROM tasks
        WHERE {SETTLED} AND agent_id IN watched ORDER BY 1 LIMIT :limit"
    ))?;
    let positions = query
        .query_map(
            named_params! {":ids":ids, ":group_id":group, ":after":after, ":head":head,
            ":limit":(COMPLETIONS_PER_PAGE+1) as i64},
            |row| row.get::<_, i64>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let has_more = positions.len() > COMPLETIONS_PER_PAGE;
    let end = if has_more {
        positions[COMPLETIONS_PER_PAGE - 1]
    } else {
        head
    };
    let preview = super::status::turn_preview_sql("record_json", ":chars");
    let tasks = records(conn,&format!("{SCOPE}
        SELECT json_object('id',id,'agent_id',agent_id,'status',status,'work_item_id',json_extract(record_json,'$.work_item_id'),
           'verdict',json_extract(record_json,'$.outcome.structured_report.verdict'),
           'summary',{preview})
        FROM tasks WHERE ({ACTIVE} OR ({SETTLED})) AND agent_id IN watched ORDER BY updated_at_ms DESC,id"),
        named_params!{":ids":ids, ":group_id":group, ":after":after, ":head":end, ":chars":SUMMARY_CHARS as i64})?;
    let changed = json(
        changed
            .iter()
            .filter(|(_, seq)| *seq <= end as u64)
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
    )?;
    let agents = records(conn,&format!("{SCOPE}
        SELECT record_json FROM agents WHERE id IN watched AND
         (status IN ('spawning','running_turn','awaiting_interrupt') OR id IN (SELECT value FROM json_each(:changed))
          OR id IN (SELECT value FROM json_each(:ids)) OR id IN (SELECT agent_id FROM tasks WHERE {SETTLED}))
         ORDER BY created_at_ms,id"),
        named_params!{":ids":ids, ":group_id":group, ":changed":changed, ":after":after, ":head":end})?;
    let pending = records(
        conn,
        &format!(
            "{SCOPE} SELECT record_json FROM interrupts WHERE status='pending'
        AND agent_id IN watched ORDER BY created_at_ms,id"
        ),
        named_params! {":ids":ids, ":group_id":group},
    )?;
    let history_pruned = conn.query_row(
        "SELECT last_removed_seq > ?1 FROM wait_retention WHERE singleton=1",
        [after],
        |row| row.get(0),
    )?;
    Ok(WaitPage {
        history_pruned,
        seq: end as u64,
        has_more,
        agents,
        tasks,
        pending,
    })
}
