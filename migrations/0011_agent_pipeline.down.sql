DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM transcode_jobs WHERE execution_mode='agent' AND status IN ('RUNNING','QUEUED')) THEN
        RAISE EXCEPTION 'Drain agent jobs before removing execution_mode';
    END IF;
END $$;
DROP TRIGGER notify_queued_task ON transcode_tasks;
DROP FUNCTION notify_queued_task();
DROP INDEX idx_tasks_worker_running;
DROP INDEX idx_tasks_org_running;
ALTER TABLE transcode_tasks DROP COLUMN max_attempts;
ALTER TABLE workers DROP COLUMN owner_id;
ALTER TABLE transcode_jobs DROP COLUMN execution_mode;
