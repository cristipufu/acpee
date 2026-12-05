CREATE TABLE IF NOT EXISTS activity_stream (singleton INTEGER PRIMARY KEY CHECK(singleton=1), id TEXT NOT NULL);
INSERT OR IGNORE INTO activity_stream VALUES (1,lower(hex(randomblob(16))));
CREATE TABLE IF NOT EXISTS activity_events (
    seq INTEGER PRIMARY KEY, at_ms INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec')*1000 AS INTEGER)),
    kind TEXT NOT NULL, status TEXT NOT NULL, item TEXT, task TEXT, agent TEXT, interrupt TEXT
);
-- Bound replay storage independently of durable work-item history.
CREATE TRIGGER IF NOT EXISTS trim_activity_events AFTER INSERT ON activity_events BEGIN
    DELETE FROM activity_events WHERE seq <= NEW.seq - 4096;
END;
CREATE TRIGGER IF NOT EXISTS item_created AFTER INSERT ON work_items BEGIN
    INSERT INTO activity_events(kind,item,status) VALUES ('work_item.created',NEW.id,NEW.state);
END;
CREATE TRIGGER IF NOT EXISTS item_updated AFTER UPDATE ON work_items BEGIN
    INSERT INTO activity_events(kind,item,status) VALUES ('work_item.updated',NEW.id,NEW.state);
END;
CREATE TRIGGER IF NOT EXISTS turn_started AFTER INSERT ON tasks BEGIN
    INSERT INTO activity_events(kind,status,item,task,agent)
    VALUES ('turn.started',NEW.status,json_extract(NEW.record_json,'$.work_item_id'),NEW.id,NEW.agent_id);
END;
CREATE TRIGGER IF NOT EXISTS turn_changed AFTER UPDATE OF status ON tasks WHEN OLD.status <> NEW.status BEGIN
    INSERT INTO activity_events(kind,status,item,task,agent)
    VALUES ('turn.changed',NEW.status,json_extract(NEW.record_json,'$.work_item_id'),NEW.id,NEW.agent_id);
END;
-- A pending interrupt can outlive the replay window. Keep its original turn
-- until the interrupt settles, independent of event trimming or task retention.
CREATE TABLE IF NOT EXISTS activity_interrupts (
    interrupt TEXT PRIMARY KEY REFERENCES interrupts(id) ON DELETE CASCADE,
    item TEXT, task TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS interrupt_created AFTER INSERT ON interrupts BEGIN
    INSERT INTO activity_interrupts(interrupt,item,task)
    SELECT NEW.id,json_extract(record_json,'$.work_item_id'),id FROM tasks
    WHERE agent_id=NEW.agent_id AND status IN ('input_required','working');
    INSERT INTO activity_events(kind,status,item,task,agent,interrupt)
    SELECT 'interrupt.changed',NEW.status,c.item,c.task,NEW.agent_id,NEW.id
    FROM (SELECT 1) LEFT JOIN activity_interrupts c ON c.interrupt=NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS interrupt_changed AFTER UPDATE OF status ON interrupts WHEN OLD.status <> NEW.status BEGIN
    INSERT INTO activity_events(kind,status,item,task,agent,interrupt)
    SELECT 'interrupt.changed',NEW.status,c.item,c.task,NEW.agent_id,NEW.id
    FROM (SELECT 1) LEFT JOIN activity_interrupts c ON c.interrupt=NEW.id;
    DELETE FROM activity_interrupts WHERE interrupt=NEW.id AND NEW.status <> 'pending';
END;
CREATE TRIGGER IF NOT EXISTS merge_started AFTER INSERT ON work_item_merges BEGIN
    INSERT INTO activity_events(kind,status,item,agent,task) VALUES ('merge.changed',NEW.status,NEW.item,NEW.agent_id,NEW.task_id);
END;
CREATE TRIGGER IF NOT EXISTS merge_changed AFTER UPDATE OF status ON work_item_merges WHEN NEW.status <> OLD.status BEGIN
    INSERT INTO activity_events(kind,status,item,agent,task) VALUES ('merge.changed',NEW.status,NEW.item,NEW.agent_id,NEW.task_id);
END;
