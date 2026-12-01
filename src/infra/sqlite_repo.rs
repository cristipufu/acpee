use crate::domain::agent::{AgentRecord, WorkerProcess};
use crate::domain::ids::{AgentId, InterruptId, TaskId};
use crate::domain::interrupt::InterruptRecord;
use crate::domain::task::{PROMPT_PREVIEW_CHARS, TaskRecord, TaskSummary};
use crate::ports::error::AppError;
use crate::ports::repository::StateRepository;
use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

/// SQLite WAL implementation of [`StateRepository`].
pub struct SqliteStateRepository {
    conn: Mutex<Connection>,
}

impl SqliteStateRepository {
    pub fn open(path: &Path) -> Result<Self, AppError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path).map_err(|e| AppError::Storage(e.to_string()))?;
        conn.busy_timeout(Duration::from_secs(5))
            .map_err(|e| AppError::Storage(e.to_string()))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| AppError::Storage(e.to_string()))?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(|e| AppError::Storage(e.to_string()))?;

        let repo = Self {
            conn: Mutex::new(conn),
        };
        repo.migrate()?;
        Ok(repo)
    }

    pub(crate) fn read_snapshot(path: &Path) -> Result<Self, AppError> {
        use rusqlite::OpenFlags;
        let storage = |e: rusqlite::Error| AppError::Storage(e.to_string());
        // The daemon lease excludes writers. With an existing WAL, SQLite's
        // exclusive reader builds the WAL index in heap memory. Without one,
        // immutable mode prevents SQLite from creating an empty WAL/SHM pair.
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY;
        let conn = if path.with_file_name("acpee.db-wal").try_exists()? {
            let vfs = if cfg!(windows) {
                "win32-none"
            } else {
                "unix-none"
            };
            let conn = Connection::open_with_flags_and_vfs(path, flags, vfs).map_err(storage)?;
            conn.pragma_update(None, "locking_mode", "EXCLUSIVE")
                .map_err(storage)?;
            conn
        } else {
            let path = path
                .to_str()
                .ok_or_else(|| AppError::Storage("non-UTF8 database path".into()))?;
            #[cfg(windows)]
            let path = path.replace('\\', "/");
            let escaped = path
                .replace('%', "%25")
                .replace('?', "%3f")
                .replace('#', "%23");
            Connection::open_with_flags(
                format!("file:{escaped}?immutable=1"),
                flags | OpenFlags::SQLITE_OPEN_URI,
            )
            .map_err(storage)?
        };
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn lock_conn(&self) -> MutexGuard<'_, Connection> {
        match self.conn.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn query_records<T>(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<T>, AppError>
    where
        crate::wire::JsonModel: for<'de> serde_with::DeserializeAs<'de, T>,
    {
        let conn = self.lock_conn();
        let storage = |e: rusqlite::Error| AppError::Storage(e.to_string());
        let mut stmt = conn.prepare(sql).map_err(storage)?;
        stmt.query_map(params, |row| row.get::<_, String>(0))
            .map_err(storage)?
            .map(|row| {
                crate::wire::decode(&row.map_err(storage)?)
                    .map_err(|e| AppError::Storage(e.to_string()))
            })
            .collect()
    }

    fn migrate(&self) -> Result<(), AppError> {
        self.lock_conn()
            .execute_batch(
                "
                CREATE TABLE IF NOT EXISTS worker_processes (
                    agent_id TEXT PRIMARY KEY, pid INTEGER NOT NULL, birth TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS agents (
                    id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    created_at_ms INTEGER NOT NULL,
                    record_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                    status TEXT NOT NULL,
                    updated_at_ms INTEGER NOT NULL,
                    record_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS interrupts (
                    id TEXT PRIMARY KEY,
                    agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
                    status TEXT NOT NULL,
                    created_at_ms INTEGER NOT NULL,
                    record_json TEXT NOT NULL
                );
                ",
            )
            .map_err(|e| AppError::Storage(e.to_string()))
    }
}

fn store_agent(conn: &Connection, record: &AgentRecord) -> Result<(), AppError> {
    let json = serde_json::to_string(&crate::wire::encode(record))
        .map_err(|e| AppError::Storage(e.to_string()))?;
    conn
            .execute(
                "INSERT INTO agents (id, status, created_at_ms, record_json)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(id) DO UPDATE SET status = excluded.status, record_json = excluded.record_json",
                params![
                    record.info.id.as_str(),
                    record.status().as_str(),
                    record.info.created_at_epoch_ms,
                    json
                ],
            )
            .map_err(|e| AppError::Storage(e.to_string()))?;
    Ok(())
}

fn store_task(conn: &Connection, record: &TaskRecord) -> Result<(), AppError> {
    let json = serde_json::to_string(&crate::wire::encode(record))
        .map_err(|e| AppError::Storage(e.to_string()))?;
    conn
            .execute(
                "INSERT INTO tasks (id, agent_id, status, updated_at_ms, record_json)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(id) DO UPDATE SET status = excluded.status, updated_at_ms = excluded.updated_at_ms, record_json = excluded.record_json",
                params![
                    record.id.as_str(),
                    record.agent_id.as_str(),
                    record.status.as_str(),
                    record.updated_at_epoch_ms,
                    json
                ],
            )
            .map_err(|e| AppError::Storage(e.to_string()))?;
    Ok(())
}

fn store_interrupt(conn: &Connection, record: &InterruptRecord) -> Result<(), AppError> {
    let json = serde_json::to_string(&crate::wire::encode(record))
        .map_err(|e| AppError::Storage(e.to_string()))?;
    conn
            .execute(
                "INSERT INTO interrupts (id, agent_id, status, created_at_ms, record_json)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(id) DO UPDATE SET status = excluded.status, record_json = excluded.record_json",
                params![
                    record.id.as_str(),
                    record.agent_id.as_str(),
                    record.status.as_str(),
                    record.created_at_epoch_ms,
                    json
                ],
            )
            .map_err(|e| AppError::Storage(e.to_string()))?;
    Ok(())
}

impl StateRepository for SqliteStateRepository {
    fn forget_agent(&self, id: &AgentId) -> Result<(), AppError> {
        self.lock_conn()
            .execute("DELETE FROM agents WHERE id=?1", [id.as_str()])
            .map_err(|e| AppError::Storage(e.to_string()))?;
        Ok(())
    }

    fn record_process(&self, agent: &AgentId, process: &WorkerProcess) -> Result<(), AppError> {
        self.lock_conn()
            .execute(
                "INSERT INTO worker_processes (agent_id,pid,birth) VALUES (?1,?2,?3)",
                params![agent.as_str(), process.pid, process.birth],
            )
            .map_err(|e| AppError::Storage(e.to_string()))?;
        Ok(())
    }

    fn forget_process(&self, agent: &AgentId) -> Result<(), AppError> {
        self.lock_conn()
            .execute(
                "DELETE FROM worker_processes WHERE agent_id=?1",
                params![agent.as_str()],
            )
            .map_err(|e| AppError::Storage(e.to_string()))?;
        Ok(())
    }

    fn owned_processes(&self) -> Result<Vec<(AgentId, WorkerProcess)>, AppError> {
        let conn = self.lock_conn();
        let storage = |e: rusqlite::Error| AppError::Storage(e.to_string());
        let mut stmt = conn
            .prepare("SELECT agent_id,pid,birth FROM worker_processes")
            .map_err(storage)?;
        stmt.query_map([], |row| {
            Ok((
                AgentId::from_raw(row.get::<_, String>(0)?),
                WorkerProcess {
                    pid: row.get(1)?,
                    birth: row.get(2)?,
                },
            ))
        })
        .map_err(storage)?
        .collect::<Result<_, _>>()
        .map_err(storage)
    }

    fn upsert_agent(&self, record: &AgentRecord) -> Result<(), AppError> {
        store_agent(&self.lock_conn(), record)
    }

    fn get_agent(&self, id: &AgentId) -> Result<Option<AgentRecord>, AppError> {
        let raw: Option<String> = self
            .lock_conn()
            .query_row(
                "SELECT record_json FROM agents WHERE id = ?1",
                params![id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| AppError::Storage(e.to_string()))?;
        raw.map(|s| crate::wire::decode(&s).map_err(|e| AppError::Storage(e.to_string())))
            .transpose()
    }

    fn list_agents(&self) -> Result<Vec<AgentRecord>, AppError> {
        let conn = self.lock_conn();
        let mut stmt = conn
            .prepare("SELECT record_json FROM agents ORDER BY created_at_ms ASC")
            .map_err(|e| AppError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map(params![], |row| row.get::<_, String>(0))
            .map_err(|e| AppError::Storage(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            let json = row.map_err(|e| AppError::Storage(e.to_string()))?;
            let rec: AgentRecord =
                crate::wire::decode(&json).map_err(|e| AppError::Storage(e.to_string()))?;
            out.push(rec);
        }
        Ok(out)
    }

    fn save_turn_state(
        &self,
        agent: &AgentRecord,
        task: &TaskRecord,
        interrupt: Option<&InterruptRecord>,
    ) -> Result<(), AppError> {
        let mut connection = self.lock_conn();
        let storage = |e: rusqlite::Error| AppError::Storage(e.to_string());
        let transaction = connection.transaction().map_err(storage)?;
        store_agent(&transaction, agent)?;
        store_task(&transaction, task)?;
        if let Some(record) = interrupt {
            store_interrupt(&transaction, record)?;
        }
        transaction.commit().map_err(storage)
    }

    fn upsert_task(&self, record: &TaskRecord) -> Result<(), AppError> {
        store_task(&self.lock_conn(), record)
    }

    fn get_task(&self, id: &TaskId) -> Result<Option<TaskRecord>, AppError> {
        let raw: Option<String> = self
            .lock_conn()
            .query_row(
                "SELECT record_json FROM tasks WHERE id = ?1",
                params![id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| AppError::Storage(e.to_string()))?;
        raw.map(|s| crate::wire::decode(&s).map_err(|e| AppError::Storage(e.to_string())))
            .transpose()
    }

    fn list_tasks(&self) -> Result<Vec<TaskRecord>, AppError> {
        let conn = self.lock_conn();
        let mut stmt = conn
            .prepare("SELECT record_json FROM tasks ORDER BY updated_at_ms DESC")
            .map_err(|e| AppError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map(params![], |row| row.get::<_, String>(0))
            .map_err(|e| AppError::Storage(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            let json = row.map_err(|e| AppError::Storage(e.to_string()))?;
            let rec: TaskRecord =
                crate::wire::decode(&json).map_err(|e| AppError::Storage(e.to_string()))?;
            out.push(rec);
        }
        Ok(out)
    }

    fn list_task_summaries(&self, since_seq: Option<u64>) -> Result<Vec<TaskSummary>, AppError> {
        self.query_records(
            "SELECT CASE WHEN ?2 IS NOT NULL AND status IN ('completed','cancelled','failed')
                    AND coalesce(json_extract(record_json, '$.settled_seq'), 0) <= ?2
                THEN json_object('id', id, 'agent_id', agent_id, 'status', status,
                    'outcome_chars', coalesce(length(json_extract(record_json, '$.outcome')),0))
                ELSE json_set(json_remove(record_json, '$.prompt', '$.settled_seq'), '$.prompt_preview',
                    substr(json_extract(record_json, '$.prompt'), 1, ?1))
                END FROM tasks ORDER BY updated_at_ms DESC",
            params![PROMPT_PREVIEW_CHARS, since_seq.map(|s| i64::try_from(s).unwrap_or(i64::MAX))],
        )
    }

    fn agent_tasks(&self, agent: &AgentId) -> Result<Vec<TaskRecord>, AppError> {
        self.query_records(
            "SELECT record_json FROM tasks WHERE agent_id = ?1 ORDER BY updated_at_ms DESC",
            params![agent.as_str()],
        )
    }

    fn upsert_interrupt(&self, record: &InterruptRecord) -> Result<(), AppError> {
        store_interrupt(&self.lock_conn(), record)
    }

    fn get_interrupt(&self, id: &InterruptId) -> Result<Option<InterruptRecord>, AppError> {
        let raw: Option<String> = self
            .lock_conn()
            .query_row(
                "SELECT record_json FROM interrupts WHERE id = ?1",
                params![id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| AppError::Storage(e.to_string()))?;
        raw.map(|s| crate::wire::decode(&s).map_err(|e| AppError::Storage(e.to_string())))
            .transpose()
    }

    fn list_pending_interrupts(&self) -> Result<Vec<InterruptRecord>, AppError> {
        let conn = self.lock_conn();
        let mut stmt = conn
            .prepare("SELECT record_json FROM interrupts WHERE status = 'pending' ORDER BY created_at_ms ASC")
            .map_err(|e| AppError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map(params![], |row| row.get::<_, String>(0))
            .map_err(|e| AppError::Storage(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            let json = row.map_err(|e| AppError::Storage(e.to_string()))?;
            let rec: InterruptRecord =
                crate::wire::decode(&json).map_err(|e| AppError::Storage(e.to_string()))?;
            out.push(rec);
        }
        Ok(out)
    }

    fn reconcile_after_crash(&self, now_epoch_ms: i64) -> Result<usize, AppError> {
        let mut reconciled = 0usize;
        for mut agent in self.list_agents()? {
            if !agent.status().is_terminal() {
                agent.transition_to(crate::domain::agent::AgentStatus::Failed)?;
                self.upsert_agent(&agent)?;
                reconciled += 1;
            }
        }
        for mut task in self.list_tasks()? {
            if !task.status.is_terminal() {
                task.status = task
                    .status
                    .transition_to(crate::domain::task::TaskLifecycleStatus::Failed)?;
                task.error_message =
                    Some("daemon restarted while task was in progress; worktree preserved".into());
                task.updated_at_epoch_ms = now_epoch_ms;
                task.settled_seq = Some(now_epoch_ms.max(0) as u64 * 1000);
                self.upsert_task(&task)?;
            }
        }
        for mut intr in self.list_pending_interrupts()? {
            intr.status = crate::domain::interrupt::InterruptStatus::Cancelled;
            self.upsert_interrupt(&intr)?;
        }
        Ok(reconciled)
    }

    fn prune_terminal_tasks_before(&self, cutoff_epoch_ms: i64) -> Result<usize, AppError> {
        let deleted = self
            .lock_conn()
            .execute(
                "DELETE FROM tasks WHERE status IN ('completed', 'failed', 'cancelled') AND updated_at_ms < ?1",
                params![cutoff_epoch_ms],
            )
            .map_err(|e| AppError::Storage(e.to_string()))?;
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::agent::{AgentStatus, RolePreset, WorkspaceMode};
    use std::path::PathBuf;
    use tempfile::tempdir;

    #[test]
    fn reconciles_stale_agents_on_daemon_restart_without_deleting_worktrees() -> Result<(), AppError>
    {
        let dir = tempdir()?;
        let repo = SqliteStateRepository::open(&dir.path().join("state.db"))?;
        let agent = AgentRecord::from_state(
            crate::domain::agent::AgentInfo {
                id: AgentId::generate(),
                name: "builder-1".into(),
                profile_id: "codex".into(),
                role: RolePreset::Builder,
                group_id: None,
                worktree_of: None,
                workspace_mode: WorkspaceMode::GitWorktree,
                workspace_owned: true,
                workspace_base: None,
                repo_root: PathBuf::from("/tmp/repo"),
                cwd: PathBuf::from("/tmp/worktree/builder-1"),
                worktree_branch: Some("acpee/builder-1".into()),
                acp_session_id: Some("sess_1".into()),
                selection: Default::default(),
                created_at_epoch_ms: 1000,
            },
            AgentStatus::RunningTurn,
        );
        repo.upsert_agent(&agent)?;

        let count = repo.reconcile_after_crash(2000)?;
        assert_eq!(count, 1);
        let loaded = repo
            .get_agent(&agent.info.id)?
            .ok_or_else(|| AppError::Storage("missing agent".into()))?;
        assert_eq!(loaded.status(), AgentStatus::Failed);
        assert_eq!(loaded.info.cwd, PathBuf::from("/tmp/worktree/builder-1"));
        Ok(())
    }
}
