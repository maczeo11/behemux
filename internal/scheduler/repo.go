package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/tenancy"
)

var ErrTaskStolen = errors.New("task lease lost to another worker")

type Repo struct{ pool *pgxpool.Pool }

func NewRepo(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

type RegisterWorkerInput struct {
	OrgID          *uuid.UUID
	Name           string
	Arch           string
	CPUCores       int
	RAMMB          int
	FreeRAMMB      int
	FreeDiskMB     int64
	Encoders       []string
	MaxConcurrency int
	CostTier       CostTier
}

// RegisterWorker inserts a worker and returns its record plus one-time bearer token.
func (r *Repo) RegisterWorker(ctx context.Context, in RegisterWorkerInput) (*Worker, string, error) {
	if in.CostTier == "" {
		in.CostTier = CostLocal
	}
	if in.MaxConcurrency <= 0 {
		in.MaxConcurrency = max(1, in.CPUCores/2)
	}
	token, _, hash, err := tenancy.GenerateAPIKey("bm_wrk")
	if err != nil {
		return nil, "", err
	}
	encJSON, _ := json.Marshal(in.Encoders)
	w := &Worker{
		ID:             uuid.New(),
		OrgID:          in.OrgID,
		Name:           in.Name,
		Arch:           in.Arch,
		CPUCores:       in.CPUCores,
		RAMMB:          in.RAMMB,
		FreeRAMMB:      in.FreeRAMMB,
		FreeDiskMB:     in.FreeDiskMB,
		Encoders:       in.Encoders,
		MaxConcurrency: in.MaxConcurrency,
		CostTier:       in.CostTier,
		Status:         "ONLINE",
	}
	err = r.pool.QueryRow(ctx, `
		INSERT INTO workers (
			id, org_id, name, arch, cpu_cores, ram_mb, free_ram_mb, free_disk_mb,
			encoders, max_concurrency, cost_tier, status, token_hash
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'ONLINE',$12)
		RETURNING last_heartbeat_at`,
		w.ID, w.OrgID, w.Name, w.Arch, w.CPUCores, w.RAMMB, w.FreeRAMMB, w.FreeDiskMB,
		encJSON, w.MaxConcurrency, string(w.CostTier), hash).Scan(&w.LastHeartbeatAt)
	if err != nil {
		return nil, "", fmt.Errorf("register worker: %w", err)
	}
	return w, token, nil
}

// LookupWorkerByToken resolves an authenticated worker from its bearer token.
func (r *Repo) LookupWorkerByToken(ctx context.Context, token string) (*Worker, error) {
	hash := tenancy.HashToken(token)
	var w Worker
	var encRaw []byte
	var costTier string
	err := r.pool.QueryRow(ctx, `
		SELECT id, org_id, name, arch, cpu_cores, ram_mb, free_ram_mb, free_disk_mb,
		       encoders, max_concurrency, active_tasks, cost_tier, status, last_heartbeat_at
		  FROM workers
		 WHERE token_hash = $1`, hash).Scan(
		&w.ID, &w.OrgID, &w.Name, &w.Arch, &w.CPUCores, &w.RAMMB, &w.FreeRAMMB, &w.FreeDiskMB,
		&encRaw, &w.MaxConcurrency, &w.ActiveTasks, &costTier, &w.Status, &w.LastHeartbeatAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	w.CostTier = CostTier(costTier)
	_ = json.Unmarshal(encRaw, &w.Encoders)
	return &w, nil
}

// HeartbeatWorker updates live worker telemetry.
func (r *Repo) HeartbeatWorker(ctx context.Context, workerID uuid.UUID, freeRAMMB int, freeDiskMB int64, activeTasks int, status string) error {
	if status == "" {
		status = "ONLINE"
	}
	_, err := r.pool.Exec(ctx, `
		UPDATE workers
		   SET free_ram_mb = $2, free_disk_mb = $3, active_tasks = $4,
		       status = $5, last_heartbeat_at = now()
		 WHERE id = $1`,
		workerID, freeRAMMB, freeDiskMB, activeTasks, status)
	return err
}

// EnqueueProbeTask creates the initial PROBE task for a job idempotently.
func (r *Repo) EnqueueProbeTask(ctx context.Context, jobID, assetID uuid.UUID, orgID *uuid.UUID) (uuid.UUID, error) {
	var id uuid.UUID
	err := r.pool.QueryRow(ctx, `
		INSERT INTO transcode_tasks (id, job_id, asset_id, org_id, task_type, rung_name, required_ram_mb)
		VALUES ($1, $2, $3, $4, 'PROBE', '', 128)
		ON CONFLICT (job_id, task_type, rung_name) DO UPDATE SET job_id = EXCLUDED.job_id
		RETURNING id`,
		uuid.New(), jobID, assetID, orgID).Scan(&id)
	return id, err
}

// FanOutRungs creates child ENCODE_RUNG tasks and a POSTER task for a probed job.
func (r *Repo) FanOutRungs(ctx context.Context, jobID, assetID uuid.UUID, orgID *uuid.UUID, ladder []transcode.Rung) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, rung := range ladder {
		ramMB, prefArch, estCost := RungRequirements(rung.Name)
		if _, err := tx.Exec(ctx, `
			INSERT INTO transcode_tasks (
				id, job_id, asset_id, org_id, task_type, rung_name,
				required_ram_mb, preferred_arch, estimated_cost
			)
			VALUES ($1,$2,$3,$4,'ENCODE_RUNG',$5,$6,$7,$8)
			ON CONFLICT (job_id, task_type, rung_name) DO NOTHING`,
			uuid.New(), jobID, assetID, orgID, rung.Name, ramMB, prefArch, estCost); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO transcode_tasks (id, job_id, asset_id, org_id, task_type, rung_name, required_ram_mb, preferred_arch, estimated_cost)
		VALUES ($1,$2,$3,$4,'POSTER','',128,'arm64',0.05)
		ON CONFLICT (job_id, task_type, rung_name) DO NOTHING`,
		uuid.New(), jobID, assetID, orgID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ClaimTask selects the next eligible task using resource matching and tenant fairness.
const claimTaskSQL = `
WITH org_load AS (
    SELECT org_id, count(*)::int AS active
      FROM transcode_tasks
     WHERE status = 'RUNNING' AND org_id IS NOT NULL
     GROUP BY org_id
),
candidate AS (
    SELECT t.id
      FROM transcode_tasks t
      LEFT JOIN org_load ol ON ol.org_id = t.org_id
      LEFT JOIN orgs o ON o.id = t.org_id
     WHERE (t.status = 'QUEUED' OR (t.status = 'RUNNING' AND t.lease_expires_at < now()))
       AND t.required_ram_mb <= $3
       AND ($4::uuid IS NULL OR t.org_id = $4::uuid)
       AND (o.id IS NULL OR COALESCE(ol.active, 0) < o.max_concurrent_tasks)
     ORDER BY
       (t.status = 'RUNNING') DESC,
       COALESCE(ol.active, 0) ASC,
       (CASE WHEN t.preferred_arch = $5 THEN 0 ELSE 1 END) ASC,
       t.created_at ASC
       FOR UPDATE OF t SKIP LOCKED
     LIMIT 1
),
claimed AS (
    UPDATE transcode_tasks t
       SET status           = 'RUNNING',
           worker_id        = $1,
           lease_expires_at = now() + ($2::double precision * interval '1 second'),
           attempt          = attempt + 1,
           started_at       = COALESCE(started_at, now())
      FROM candidate c
     WHERE t.id = c.id
 RETURNING t.id, t.job_id, t.asset_id, t.org_id, t.task_type, t.rung_name,
           t.required_ram_mb, t.preferred_arch, t.estimated_cost, t.attempt
)
SELECT c.id, c.job_id, c.asset_id, c.org_id, c.task_type, c.rung_name,
       c.required_ram_mb, COALESCE(c.preferred_arch,''), c.estimated_cost, c.attempt,
       a.storage_key, a.content_type, a.purpose, j.pipeline_version
  FROM claimed c
  JOIN media_assets a ON a.id = c.asset_id
  JOIN transcode_jobs j ON j.id = c.job_id`

// ClaimTask atomically claims the best matching task for w.
func (r *Repo) ClaimTask(ctx context.Context, w *Worker, leaseTTL time.Duration) (*Task, error) {
	if w.Status != "ONLINE" || w.ActiveTasks >= w.MaxConcurrency || w.FreeDiskMB < minWorkerScratchDiskMB {
		return nil, nil
	}
	var t Task
	var taskType string
	err := r.pool.QueryRow(ctx, claimTaskSQL,
		w.ID, leaseTTL.Seconds(), w.FreeRAMMB, w.OrgID, w.Arch,
	).Scan(
		&t.ID, &t.JobID, &t.AssetID, &t.OrgID, &taskType, &t.RungName,
		&t.RequiredRAMMB, &t.PreferredArch, &t.EstimatedCost, &t.Attempt,
		&t.StorageKey, &t.ContentType, &t.Purpose, &t.PipelineVersion,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	t.Type = TaskType(taskType)
	t.Status = "RUNNING"
	t.WorkerID = &w.ID

	_, _ = r.pool.Exec(ctx, `UPDATE workers SET active_tasks = active_tasks + 1 WHERE id = $1`, w.ID)
	return &t, nil
}

// HeartbeatTask extends a task lease if workerID still owns it.
func (r *Repo) HeartbeatTask(ctx context.Context, taskID, workerID uuid.UUID, leaseTTL time.Duration, progress, speed float64) (bool, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE transcode_tasks
		   SET lease_expires_at = now() + ($3::double precision * interval '1 second'),
		       progress = $4, speed = $5
		 WHERE id = $1 AND worker_id = $2 AND status = 'RUNNING'`,
		taskID, workerID, leaseTTL.Seconds(), progress, speed)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// GetOwnedRunningTask verifies workerID currently holds an active lease on taskID.
func (r *Repo) GetOwnedRunningTask(ctx context.Context, taskID, workerID uuid.UUID) (*Task, error) {
	var t Task
	var taskType string
	err := r.pool.QueryRow(ctx, `
		SELECT t.id, t.job_id, t.asset_id, t.org_id, t.task_type, t.rung_name, j.pipeline_version
		  FROM transcode_tasks t
		  JOIN transcode_jobs j ON j.id = t.job_id
		 WHERE t.id = $1 AND t.worker_id = $2 AND t.status = 'RUNNING'`,
		taskID, workerID).Scan(&t.ID, &t.JobID, &t.AssetID, &t.OrgID, &taskType, &t.RungName, &t.PipelineVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskStolen
	}
	if err != nil {
		return nil, err
	}
	t.Type = TaskType(taskType)
	return &t, nil
}

// CompleteTask marks a running task SUCCEEDED and returns whether all ENCODE_RUNG tasks for the job are done.
func (r *Repo) CompleteTask(ctx context.Context, taskID, workerID uuid.UUID, result []byte) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var jobID uuid.UUID
	err = tx.QueryRow(ctx, `
		UPDATE transcode_tasks
		   SET status = 'SUCCEEDED', progress = 1, finished_at = now(),
		       lease_expires_at = NULL, result = $3, error = NULL
		 WHERE id = $1 AND worker_id = $2 AND status = 'RUNNING'
		RETURNING job_id`, taskID, workerID, result).Scan(&jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrTaskStolen
	}
	if err != nil {
		return false, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE workers SET active_tasks = GREATEST(0, active_tasks - 1) WHERE id = $1`, workerID); err != nil {
		return false, err
	}

	var remaining int
	if err := tx.QueryRow(ctx, `
		SELECT count(*)::int FROM transcode_tasks
		 WHERE job_id = $1 AND task_type = 'ENCODE_RUNG' AND status <> 'SUCCEEDED'`, jobID).Scan(&remaining); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return remaining == 0, nil
}

// FailTask returns retryable tasks to QUEUED or marks them FAILED permanently.
func (r *Repo) FailTask(ctx context.Context, taskID, workerID uuid.UUID, reason string, retryable bool) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var tagRows int64
	if retryable {
		tag, err := tx.Exec(ctx, `
			UPDATE transcode_tasks
			   SET status = 'QUEUED', worker_id = NULL, lease_expires_at = NULL, error = $3
			 WHERE id = $1 AND worker_id = $2 AND status = 'RUNNING'`,
			taskID, workerID, reason)
		if err != nil {
			return err
		}
		tagRows = tag.RowsAffected()
	} else {
		tag, err := tx.Exec(ctx, `
			UPDATE transcode_tasks
			   SET status = 'FAILED', finished_at = now(), lease_expires_at = NULL, error = $3
			 WHERE id = $1 AND worker_id = $2 AND status = 'RUNNING'`,
			taskID, workerID, reason)
		if err != nil {
			return err
		}
		tagRows = tag.RowsAffected()
	}
	if tagRows == 0 {
		return ErrTaskStolen
	}
	if _, err := tx.Exec(ctx, `
		UPDATE workers SET active_tasks = GREATEST(0, active_tasks - 1) WHERE id = $1`, workerID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
