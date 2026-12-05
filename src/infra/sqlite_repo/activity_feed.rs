use super::SqliteStateRepository;
use crate::ports::{
    activity_feed::{ActivityFeed, Change, ChangePage},
    error::AppError,
};
use rusqlite::params;

impl ActivityFeed for SqliteStateRepository {
    fn poll_changes(
        &self,
        cursor: Option<&str>,
        max_age_ms: Option<u64>,
        limit: usize,
    ) -> Result<ChangePage, AppError> {
        let mut connection = self.lock_conn();
        let tx = connection.transaction()?;
        let stream: String = tx.query_row(
            "SELECT id FROM activity_stream WHERE singleton=1",
            [],
            |row| row.get(0),
        )?;
        let (oldest, head): (i64, i64) = tx.query_row(
            "SELECT coalesce(min(seq),1),coalesce(max(seq),0) FROM activity_events",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let position = |seq| format!("{stream}.{seq}");
        let mut page = ChangePage {
            changes: Vec::new(),
            cursor: position(head),
            truncated: false,
            has_more: false,
        };
        let Some(cursor) = cursor else {
            return Ok(page);
        };
        let supplied = cursor
            .split_once('.')
            .filter(|(id, _)| *id == stream)
            .and_then(|(_, seq)| seq.parse::<i64>().ok());
        let oldest_cursor = oldest - 1;
        let mut after = supplied
            .filter(|n| (oldest_cursor..=head).contains(n))
            .unwrap_or(oldest_cursor);
        page.truncated = supplied != Some(after);
        if let Some(age) = max_age_ms {
            let floor: i64 = tx.query_row(
                "SELECT coalesce(max(seq),0) FROM activity_events
                 WHERE at_ms < CAST(unixepoch('subsec')*1000 AS INTEGER)-?1",
                [i64::try_from(age).unwrap_or(i64::MAX)],
                |row| row.get(0),
            )?;
            if floor > after {
                after = floor;
                page.truncated = true;
            }
        }
        let mut statement = tx.prepare(
            "SELECT seq, strftime('%Y-%m-%dT%H:%M:%fZ',at_ms/1000.0,'unixepoch'),
                    kind,status,item,task,agent,interrupt
             FROM activity_events WHERE seq>?1 ORDER BY seq LIMIT ?2",
        )?;
        let mut rows = statement.query(params![
            after,
            i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX)
        ])?;
        while let Some(r) = rows.next()? {
            if page.changes.len() == limit {
                page.has_more = true;
                break;
            }
            page.cursor = position(r.get::<_, i64>(0)?);
            page.changes.push(Change {
                id: page.cursor.clone(),
                timestamp: r.get(1)?,
                kind: r.get(2)?,
                status: r.get(3)?,
                work_item_id: r.get(4)?,
                task_id: r.get(5)?,
                agent_id: r.get(6)?,
                interrupt_id: r.get(7)?,
            });
        }
        Ok(page)
    }
}
