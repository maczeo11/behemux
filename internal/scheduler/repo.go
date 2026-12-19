package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
	OwnerID        *uuid.UUID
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
		OwnerID:        in.OwnerID,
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
			encoders, max_concurrency, cost_tier, status, token_hash,owner_id
		)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'ONLINE',$12,$13)
		RETURNING last_heartbeat_at`,
		w.ID, w.OrgID, w.Name, w.Arch, w.CPUCores, w.RAMMB, w.FreeRAMMB, w.FreeDiskMB,
		encJSON, w.MaxConcurrency, string(w.CostTier), hash, w.OwnerID).Scan(&w.LastHeartbeatAt)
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
		       encoders, max_concurrency, active_tasks, cost_tier, status, last_heartbeat_at,owner_id
		  FROM workers
		 WHERE token_hash = $1`, hash).Scan(
		&w.ID, &w.OrgID, &w.Name, &w.Arch, &w.CPUCores, &w.RAMMB, &w.FreeRAMMB, &w.FreeDiskMB,
		&encRaw, &w.MaxConcurrency, &w.ActiveTasks, &costTier, &w.Status, &w.LastHeartbeatAt, &w.OwnerID)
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

func fanOutRungs(ctx context.Context, tx pgx.Tx, jobID, assetID uuid.UUID, orgID *uuid.UUID, ladder []transcode.Rung) error {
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
	return nil
}

// ClaimTask selects the next eligible task using resource matching within a worker’s tenant.
const claimTaskSQL = `
WITH candidate AS (
    SELECT t.id
      FROM transcode_tasks t
      JOIN media_assets a ON a.id=t.asset_id
      JOIN transcode_jobs j ON j.id=t.job_id
     WHERE (t.status='QUEUED' OR (t.status='RUNNING' AND t.lease_expires_at<=now()))
       AND t.task_type <> 'ASSEMBLE' AND t.attempt<t.max_attempts
       AND j.execution_mode='agent' AND j.status IN ('QUEUED','RUNNING')
       AND t.required_ram_mb <= $3
       AND t.org_id IS NOT DISTINCT FROM $4::uuid
       AND ($4::uuid IS NOT NULL OR a.owner_id=$6::uuid)
       AND (t.task_type<>'ENCODE_RUNG' OR $7)
     ORDER BY (t.status='RUNNING') DESC, (t.preferred_arch=$5) DESC NULLS LAST,
       t.created_at ASC
       FOR UPDATE OF t SKIP LOCKED
     LIMIT 1
),
claimed AS (
    UPDATE transcode_tasks t
       SET status           = 'RUNNING',
           worker_id        = $1,
           lease_expires_at = now() + ($2::double precision * interval '1 second'),
           attempt          = attempt + 1, progress=0, speed=NULL, error=NULL,
           started_at       = COALESCE(started_at, now())
      FROM candidate c
     WHERE t.id = c.id
 RETURNING t.id, t.job_id, t.asset_id, t.org_id, t.task_type, t.rung_name,
           t.required_ram_mb, t.preferred_arch, t.estimated_cost, t.attempt
)
SELECT c.id, c.job_id, c.asset_id, c.org_id, c.task_type, c.rung_name,
       c.required_ram_mb, COALESCE(c.preferred_arch,''), c.estimated_cost, c.attempt,
       a.storage_key, a.content_type, a.purpose, j.pipeline_version,COALESCE(a.duration_secs,0)
  FROM claimed c
  JOIN media_assets a ON a.id = c.asset_id
  JOIN transcode_jobs j ON j.id = c.job_id`

// ClaimTask atomically claims the best matching task for w.
func (r *Repo) ClaimTask(ctx context.Context, w *Worker, leaseTTL time.Duration) (*Task, error) {
	if w.Status != "ONLINE" || w.FreeDiskMB < minWorkerScratchDiskMB {
		return nil, nil
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Serialize quota decisions by worker and tenant. Expired leases consume no slots.
	var capacity int
	if err = tx.QueryRow(ctx, "SELECT max_concurrency FROM workers WHERE id=$1 AND status='ONLINE' FOR UPDATE", w.ID).Scan(&capacity); err != nil {
		return nil, err
	}
	var active int
	if err = tx.QueryRow(ctx, "SELECT count(*) FROM transcode_tasks WHERE worker_id=$1 AND status='RUNNING' AND lease_expires_at>now()", w.ID).Scan(&active); err != nil {
		return nil, err
	}
	if active >= capacity {
		return nil, nil
	}
	if w.OrgID != nil {
		var limit, used int
		if err = tx.QueryRow(ctx, "SELECT max_concurrent_tasks FROM orgs WHERE id=$1 FOR UPDATE", w.OrgID).Scan(&limit); err != nil {
			return nil, err
		}
		if err = tx.QueryRow(ctx, "SELECT count(*) FROM transcode_tasks WHERE org_id=$1 AND status='RUNNING' AND task_type<>'ASSEMBLE' AND lease_expires_at>now()", w.OrgID).Scan(&used); err != nil {
			return nil, err
		}
		if used >= limit {
			return nil, nil
		}
	}
	var t Task
	var taskType string
	err = tx.QueryRow(ctx, claimTaskSQL,
		w.ID, leaseTTL.Seconds(), w.FreeRAMMB, w.OrgID, w.Arch, w.OwnerID, len(w.Encoders) == 0 || slices.Contains(w.Encoders, "libx264"),
	).Scan(
		&t.ID, &t.JobID, &t.AssetID, &t.OrgID, &taskType, &t.RungName,
		&t.RequiredRAMMB, &t.PreferredArch, &t.EstimatedCost, &t.Attempt,
		&t.StorageKey, &t.ContentType, &t.Purpose, &t.PipelineVersion, &t.DurationSecs,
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

	if _, err = tx.Exec(ctx, "UPDATE workers SET active_tasks=$2 WHERE id=$1", w.ID, active+1); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &t, nil
}

// HeartbeatTask extends a task lease if workerID still owns it.
func (r *Repo) HeartbeatTask(ctx context.Context, taskID, workerID uuid.UUID, attempt int, leaseTTL time.Duration, progress, speed float64) (bool, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE transcode_tasks
		   SET lease_expires_at = now() + ($3::double precision * interval '1 second'),
		       progress = $4, speed = $5
		 WHERE id = $1 AND worker_id = $2 AND status = 'RUNNING' AND attempt=$6 AND lease_expires_at>clock_timestamp()`,
		taskID, workerID, leaseTTL.Seconds(), progress, speed, attempt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// GetOwnedRunningTask verifies workerID currently holds an active lease on taskID.
func (r *Repo) GetOwnedRunningTask(ctx context.Context, taskID, workerID uuid.UUID, attempt int) (*Task, error) {
	var t Task
	var taskType string
	err := r.pool.QueryRow(ctx, `
		SELECT t.id, t.job_id, t.asset_id, t.org_id, t.task_type, t.rung_name, j.pipeline_version
		  FROM transcode_tasks t
		  JOIN transcode_jobs j ON j.id = t.job_id
		 WHERE t.id = $1 AND t.worker_id = $2 AND t.status = 'RUNNING' AND t.attempt=$3 AND t.lease_expires_at>clock_timestamp()`,
		taskID, workerID, attempt).Scan(&t.ID, &t.JobID, &t.AssetID, &t.OrgID, &taskType, &t.RungName, &t.PipelineVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskStolen
	}
	if err != nil {
		return nil, err
	}
	t.Type = TaskType(taskType)
	t.Attempt = attempt
	return &t, nil
}
