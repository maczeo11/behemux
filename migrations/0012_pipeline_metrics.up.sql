-- One record per agent lease. ASSEMBLE runs in the API, outside worker capacity.
CREATE TABLE task_attempts (
    task_id UUID NOT NULL REFERENCES transcode_tasks(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    worker_id UUID NOT NULL,
    queued_at TIMESTAMPTZ NOT NULL,
    claimed_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    outcome TEXT CHECK (outcome IN ('SUCCEEDED','FAILED','CANCELLED','RETRY','EXPIRED')),
    previous_expiry TIMESTAMPTZ,
    PRIMARY KEY (task_id, attempt)
);
CREATE INDEX idx_attempt_claimed ON task_attempts(claimed_at);
CREATE INDEX idx_attempt_ended ON task_attempts(ended_at) WHERE ended_at IS NOT NULL;
CREATE INDEX idx_agent_finished ON transcode_jobs(finished_at)
    WHERE execution_mode='agent' AND finished_at IS NOT NULL;
CREATE INDEX idx_online_heartbeat ON workers(last_heartbeat_at) WHERE status='ONLINE';

CREATE FUNCTION record_task_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    observed TIMESTAMPTZ := clock_timestamp();
    expired BOOLEAN;
    previous_end TIMESTAMPTZ;
    previous_outcome TEXT;
BEGIN
    -- A direct reclaim changes the attempt while status remains RUNNING.
    IF OLD.status = 'RUNNING' THEN
        expired := OLD.lease_expires_at <= observed AND NEW.status IN ('RUNNING','QUEUED','FAILED');
        UPDATE task_attempts
           SET ended_at = CASE WHEN expired THEN OLD.lease_expires_at ELSE observed END,
               outcome = CASE WHEN expired THEN 'EXPIRED'
                              WHEN NEW.status='QUEUED' THEN 'RETRY' ELSE NEW.status END
         WHERE task_id=OLD.id AND attempt=OLD.attempt;
    END IF;
    IF NEW.status='RUNNING' THEN
        IF NEW.attempt > 1 THEN
            SELECT ended_at, outcome INTO previous_end, previous_outcome
            FROM task_attempts WHERE task_id=NEW.id AND attempt=NEW.attempt-1;
        END IF;
        INSERT INTO task_attempts(task_id,attempt,worker_id,queued_at,claimed_at,previous_expiry)
        VALUES (NEW.id, NEW.attempt, NEW.worker_id,
                COALESCE(previous_end, CASE WHEN NEW.attempt=1 THEN NEW.created_at ELSE OLD.updated_at END),
                observed, CASE WHEN previous_outcome='EXPIRED' THEN previous_end END);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER record_task_attempt AFTER UPDATE OF status,attempt ON transcode_tasks
    FOR EACH ROW WHEN (NEW.task_type <> 'ASSEMBLE' AND
        (OLD.status IS DISTINCT FROM NEW.status OR OLD.attempt <> NEW.attempt))
    EXECUTE FUNCTION record_task_attempt();
