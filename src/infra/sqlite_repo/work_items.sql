CREATE TABLE IF NOT EXISTS work_items (
    id TEXT PRIMARY KEY, title TEXT NOT NULL, description TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('open','done','cancelled')), resolution TEXT
);
CREATE INDEX IF NOT EXISTS items_by_state ON work_items(state);
CREATE TABLE IF NOT EXISTS work_item_dependencies (
    item TEXT NOT NULL REFERENCES work_items(id), dependency TEXT NOT NULL REFERENCES work_items(id),
    PRIMARY KEY (item, dependency)
);
-- Keep the role and workspace as they were when the turn began. Archive the
-- turn only when the ordinary retention policy or agent teardown removes it.
CREATE TABLE IF NOT EXISTS work_item_turns (
    task_id TEXT PRIMARY KEY, item TEXT NOT NULL REFERENCES work_items(id), agent_id TEXT NOT NULL,
    name TEXT NOT NULL, role TEXT NOT NULL, cwd TEXT NOT NULL, worktree_branch TEXT, archived_task TEXT
);
CREATE INDEX IF NOT EXISTS turns_by_work_item ON work_item_turns(item);
CREATE TRIGGER IF NOT EXISTS archive_work_item_turn BEFORE DELETE ON tasks
BEGIN
    UPDATE work_item_turns SET archived_task = OLD.record_json WHERE task_id = OLD.id;
END;
CREATE TABLE IF NOT EXISTS work_item_merges (
    task_id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    item TEXT NOT NULL REFERENCES work_items(id), agent_id TEXT NOT NULL,
    strategy TEXT NOT NULL, status TEXT NOT NULL, outcome TEXT, error TEXT
);
CREATE INDEX IF NOT EXISTS merges_by_work_item ON work_item_merges(item);
CREATE UNIQUE INDEX IF NOT EXISTS active_work_item_merge ON work_item_merges(agent_id) WHERE status = 'pending';

CREATE VIEW IF NOT EXISTS work_item_merge_history AS
SELECT task_id, item, rowid AS ordinal, json_object(
    'task_id',task_id, 'created_at',created_at, 'updated_at',updated_at,
    'agent_id',agent_id, 'strategy',json(strategy), 'status',status, 'outcome',json(outcome), 'error',error
) AS record_json FROM work_item_merges;

CREATE VIEW IF NOT EXISTS work_item_summaries AS
SELECT w.id, w.state,
    json_object('work_item_id', w.id, 'title', w.title, 'state', w.state,
        'depends_on', json((SELECT json_group_array(dependency ORDER BY dependency) FROM work_item_dependencies WHERE item=w.id)),
        'unmet_dependencies', json((SELECT json_group_array(d.dependency ORDER BY d.dependency)
            FROM work_item_dependencies d JOIN work_items p ON p.id=d.dependency WHERE d.item=w.id AND p.state <> 'done')),
        'active_agent_ids', json((SELECT json_group_array(DISTINCT t.agent_id ORDER BY t.agent_id)
            FROM tasks t INDEXED BY tasks_active JOIN work_item_turns l ON l.task_id=t.id WHERE l.item=w.id AND t.status IN ('working', 'input_required'))),
        'merge_in_progress', json(CASE WHEN EXISTS (SELECT 1 FROM work_item_merges WHERE item=w.id AND status='pending')
            THEN 'true' ELSE 'false' END)
    ) AS summary
FROM work_items w;
