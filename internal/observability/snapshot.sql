-- One consistent PostgreSQL snapshot for all API replicas. The lookback is
-- five minutes. Histories cover agents only, excluding API assembly leases.
WITH online AS (
    SELECT id, max_concurrency FROM workers
    WHERE status='ONLINE' AND last_heartbeat_at >= now()-interval '45 seconds'
), capacity AS (
    SELECT count(*) AS online_workers, coalesce(sum(max_concurrency),0) AS worker_slots
    FROM online
), backlog AS (
    SELECT count(*) FILTER (WHERE t.status='QUEUED') AS queued_tasks,
           count(*) FILTER (WHERE t.status='RUNNING' AND t.lease_expires_at<=now()) AS expired_leases,
           count(*) FILTER (WHERE t.status='RUNNING' AND t.lease_expires_at>now()
                              AND o.id IS NOT NULL) AS busy_slots,
           coalesce(max(extract(epoch FROM now()-t.updated_at))
               FILTER (WHERE t.status='QUEUED'),0) AS oldest_queued_seconds
    FROM transcode_tasks t LEFT JOIN online o ON t.worker_id=o.id
    JOIN transcode_jobs j ON j.id=t.job_id
    WHERE t.status IN ('QUEUED','RUNNING') AND t.task_type<>'ASSEMBLE' AND j.execution_mode='agent'
), claims AS (
    SELECT count(*) FILTER (WHERE attempt=1) AS first_claims_5m,
           count(*) FILTER (WHERE attempt>1) AS retries_5m,
           count(previous_expiry) AS recoveries_5m,
           percentile_cont(.5) WITHIN GROUP (ORDER BY extract(epoch FROM claimed_at-queued_at))
               FILTER (WHERE attempt=1) AS queue_p50_seconds,
           percentile_cont(.95) WITHIN GROUP (ORDER BY extract(epoch FROM claimed_at-queued_at))
               FILTER (WHERE attempt=1) AS queue_p95_seconds,
           percentile_cont(.95) WITHIN GROUP (ORDER BY extract(epoch FROM claimed_at-previous_expiry))
               FILTER (WHERE previous_expiry IS NOT NULL) AS recovery_p95_seconds
    FROM task_attempts WHERE claimed_at>=now()-interval '5 minutes'
), finished AS (
    SELECT count(*) FILTER (WHERE outcome='SUCCEEDED') AS tasks_succeeded_5m,
           count(*) FILTER (WHERE outcome='EXPIRED') AS leases_expired_5m
    FROM task_attempts WHERE ended_at>=now()-interval '5 minutes'
), jobs AS (
    SELECT count(*) FILTER (WHERE status='SUCCEEDED') AS videos_ready_5m,
           count(*) FILTER (WHERE status='FAILED') AS jobs_failed_5m,
           percentile_cont(.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at-created_at))
               FILTER (WHERE status='SUCCEEDED') AS ready_p95_seconds
    FROM transcode_jobs
    WHERE execution_mode='agent' AND finished_at>=now()-interval '5 minutes'
), notifications AS (
    SELECT count(*) AS notifications_pending,
           coalesce(max(extract(epoch FROM now()-created_at)),0) AS oldest_notification_seconds
    FROM outbox WHERE published_at IS NULL AND event_type='task.available'
)
SELECT to_jsonb(capacity) || to_jsonb(backlog) || to_jsonb(claims) ||
       to_jsonb(finished) || to_jsonb(jobs) || to_jsonb(notifications) ||
       jsonb_build_object('videos_per_second',videos_ready_5m/300.0,
                          'worker_utilization_ratio',busy_slots::float8/nullif(worker_slots,0))
FROM capacity,backlog,claims,finished,jobs,notifications;
