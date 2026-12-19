-- Existing jobs remain exclusively owned by the direct worker pool.
ALTER TABLE transcode_jobs ADD COLUMN execution_mode TEXT NOT NULL DEFAULT 'direct'
    CHECK (execution_mode IN ('direct','agent'));
ALTER TABLE workers ADD COLUMN owner_id UUID REFERENCES users(id);
ALTER TABLE transcode_tasks ADD COLUMN max_attempts INT NOT NULL DEFAULT 4 CHECK (max_attempts > 0);
CREATE INDEX idx_tasks_org_running ON transcode_tasks(org_id,lease_expires_at) WHERE status='RUNNING';
CREATE INDEX idx_tasks_worker_running ON transcode_tasks(worker_id,lease_expires_at) WHERE status='RUNNING';

-- Every enqueue and explicit retry creates a wake-up in the same transaction.
CREATE FUNCTION notify_queued_task() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO outbox(event_id,event_type,aggregate_type,aggregate_id,payload)
    SELECT gen_random_uuid(),'task.available','transcode_task',NEW.id,
           jsonb_build_object('task_id', NEW.id, 'org_id', NEW.org_id,
                              'owner_id', owner_id, 'type', NEW.task_type)
    FROM media_assets WHERE id=NEW.asset_id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER notify_queued_task AFTER INSERT OR UPDATE OF status ON transcode_tasks
    FOR EACH ROW WHEN (NEW.status='QUEUED') EXECUTE FUNCTION notify_queued_task();
