-- Only active records belong in the indexes used by the sidebar.
CREATE INDEX IF NOT EXISTS agents_visible ON agents(created_at_ms) WHERE status <> 'terminated';
CREATE INDEX IF NOT EXISTS tasks_active ON tasks(updated_at_ms) WHERE status IN ('working', 'input_required');
CREATE INDEX IF NOT EXISTS interrupts_pending ON interrupts(created_at_ms) WHERE status = 'pending';

-- Count existing history once on upgrade. Inserts, retention and cascading deletes
-- maintain the totals in the same transaction as the affected records.
CREATE TABLE IF NOT EXISTS status_counts (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    agents INTEGER NOT NULL,
    tasks INTEGER NOT NULL
);
INSERT INTO status_counts
    SELECT 1, (SELECT count(*) FROM agents), (SELECT count(*) FROM tasks)
    WHERE NOT EXISTS (SELECT 1 FROM status_counts);
CREATE TRIGGER IF NOT EXISTS count_agent_insert AFTER INSERT ON agents
    BEGIN UPDATE status_counts SET agents = agents + 1; END;
CREATE TRIGGER IF NOT EXISTS count_agent_delete AFTER DELETE ON agents
    BEGIN UPDATE status_counts SET agents = agents - 1; END;
CREATE TRIGGER IF NOT EXISTS count_task_insert AFTER INSERT ON tasks
    BEGIN UPDATE status_counts SET tasks = tasks + 1; END;
CREATE TRIGGER IF NOT EXISTS count_task_delete AFTER DELETE ON tasks
    BEGIN UPDATE status_counts SET tasks = tasks - 1; END;
