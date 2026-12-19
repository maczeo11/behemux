package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/maczeo11/behemux/internal/media/transcode"
)

// ErrRejected is returned after a probe rejection has been committed.
var ErrRejected = errors.New("media rejected by probe validation")

func outputPrefix(t *Task) string {
	name := t.RungName
	if t.Type == TaskPoster {
		name = "poster"
	}
	return path.Join(transcode.RenditionPrefix(t.AssetID.String(), t.PipelineVersion, name), fmt.Sprintf("attempt-%d", t.Attempt))
}

// Lock the parent first. Two simultaneous final completions must see one another
// before deciding whether the single ASSEMBLE task is due.
func lockTask(ctx context.Context, tx pgx.Tx, id, worker uuid.UUID, attempt int) (*Task, int, error) {
	var t Task
	var limit int
	err := tx.QueryRow(ctx, `
 SELECT t.id,t.job_id,t.asset_id,t.org_id,t.task_type,t.rung_name,t.attempt,t.max_attempts,j.pipeline_version,a.purpose,a.content_type
 FROM transcode_tasks t JOIN transcode_jobs j ON j.id=t.job_id JOIN media_assets a ON a.id=t.asset_id
 WHERE t.id=$1 AND j.execution_mode='agent' AND j.status IN ('QUEUED','RUNNING')
 FOR UPDATE OF j`, id).Scan(&t.ID, &t.JobID, &t.AssetID, &t.OrgID, &t.Type, &t.RungName, &t.Attempt, &limit, &t.PipelineVersion, &t.Purpose, &t.ContentType)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, ErrTaskStolen
	}
	if err != nil {
		return nil, 0, err
	}
	var owned bool
	err = tx.QueryRow(ctx, `SELECT true FROM transcode_tasks WHERE id=$1 AND status='RUNNING'
 AND worker_id=$2 AND attempt=$3 AND lease_expires_at>clock_timestamp() FOR UPDATE`, id, worker, attempt).Scan(&owned)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, ErrTaskStolen
	}
	return &t, limit, err
}

func (r *Repo) CompleteTask(ctx context.Context, id, worker uuid.UUID, attempt int, result []byte) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	t, _, err := lockTask(ctx, tx, id, worker, attempt)
	if err != nil {
		return false, err
	}
	if t.Type == TaskProbe {
		p, err := transcode.ParseProbe(result)
		if err == nil {
			err = p.Validate(transcode.Purpose(t.Purpose), t.ContentType)
		}
		if err == nil && math.IsNaN(p.DurationSecs) {
			err = errors.New("invalid duration")
		}
		if err != nil {
			if err = stopJob(ctx, tx, t, "REJECTED", err.Error()); err != nil {
				return false, err
			}
			if err := tx.Commit(ctx); err != nil {
				return false, err
			}
			return false, ErrRejected
		}
		w, h := p.DisplayDimensions()
		if _, err = tx.Exec(ctx, `UPDATE media_assets SET status='TRANSCODING',probe=$2::jsonb #- '{format,filename}',
 duration_secs=$3,width=$4,height=$5,rotation=$6 WHERE id=$1`, t.AssetID, result, p.DurationSecs, w, h, p.Rotation); err != nil {
			return false, err
		}
		if err = fanOutRungs(ctx, tx, t.JobID, t.AssetID, t.OrgID, transcode.LadderFor(h)); err != nil {
			return false, err
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE transcode_tasks SET status='SUCCEEDED',progress=1,finished_at=now(),lease_expires_at=NULL WHERE id=$1`, id); err != nil {
		return false, err
	}
	ready, err := advance(ctx, tx, t)
	if err != nil {
		return false, err
	}
	return ready, tx.Commit(ctx)
}

func advance(ctx context.Context, tx pgx.Tx, t *Task) (bool, error) {
	var remaining int
	err := tx.QueryRow(ctx, `SELECT count(*) FROM transcode_tasks WHERE job_id=$1 AND task_type<>'ASSEMBLE' AND status NOT IN ('SUCCEEDED','FAILED')`, t.JobID).Scan(&remaining)
	if err != nil {
		return false, err
	}
	if remaining == 0 {
		if _, err = tx.Exec(ctx, `INSERT INTO transcode_tasks(id,job_id,asset_id,org_id,task_type)
 VALUES(gen_random_uuid(),$1,$2,$3,'ASSEMBLE') ON CONFLICT DO NOTHING`, t.JobID, t.AssetID, t.OrgID); err != nil {
			return false, err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE transcode_jobs SET status='RUNNING',started_at=COALESCE(started_at,now()),
 progress=(SELECT count(*) FILTER(WHERE status IN ('SUCCEEDED','FAILED'))::float8/(count(*)+1)
 FROM transcode_tasks WHERE job_id=$1 AND task_type<>'ASSEMBLE') WHERE id=$1`, t.JobID)
	return remaining == 0, err
}

func (r *Repo) FailTask(ctx context.Context, id, worker uuid.UUID, attempt int, reason string, retryable bool) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	t, limit, err := lockTask(ctx, tx, id, worker, attempt)
	if err != nil {
		return err
	}
	if retryable && attempt < limit {
		_, err = tx.Exec(ctx, `UPDATE transcode_tasks SET status='QUEUED',worker_id=NULL,lease_expires_at=NULL,error=left($2,1024) WHERE id=$1`, id, reason)
	} else {
		err = stopJob(ctx, tx, t, "FAILED", reason)
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func stopJob(ctx context.Context, tx pgx.Tx, t *Task, status, reason string) error {
	if _, err := tx.Exec(ctx, `UPDATE transcode_tasks SET status='FAILED',error=left($2,1024),finished_at=now(),lease_expires_at=NULL WHERE id=$1`, t.ID, reason); err != nil {
		return err
	}
	// A poster is optional. A video with a missing rung cannot be published.
	if t.Type == TaskPoster {
		_, err := advance(ctx, tx, t)
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE transcode_tasks SET status='CANCELLED',lease_expires_at=NULL,finished_at=now() WHERE job_id=$1 AND status IN ('QUEUED','RUNNING')`, t.JobID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE transcode_jobs SET status='FAILED',error=left($2,1024),finished_at=now() WHERE id=$1`, t.JobID, reason); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE media_assets SET status=$2,reject_reason=left($3,1024) WHERE id=$1`, t.AssetID, status, reason); err != nil {
		return err
	}
	event := "media.transcode.failed"
	if status == "REJECTED" {
		event = "media.transcode.rejected"
	}
	return terminalEvent(ctx, tx, t, event)
}

func terminalEvent(ctx context.Context, tx pgx.Tx, t *Task, event string) error {
	payload, err := json.Marshal(map[string]any{"asset_id": t.AssetID, "job_id": t.JobID, "pipeline_version": t.PipelineVersion})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox(event_id,event_type,aggregate_type,aggregate_id,payload)
 VALUES(gen_random_uuid(),$1,'media_asset',$2,$3)`, event, t.AssetID, payload)
	return err
}
