package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/maczeo11/behemux/internal/media/transcode"
)

type MasterStore interface {
	Put(context.Context, string, io.Reader, int64, string) error
}

// RunMaintenance recovers abandoned leases and assembles completed jobs even
// after a restart or missed notification. Each API replica may run this loop.
func (r *Repo) RunMaintenance(ctx context.Context, n *Notifications, store MasterStore, log *slog.Logger) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for range 100 {
			found, err := r.recoverExpired(ctx)
			if err != nil {
				log.Error("recover expired lease", "error", err)
			}
			if !found || err != nil {
				break
			}
		}
		for ctx.Err() == nil {
			found, err := r.AssembleNext(ctx, store)
			if err != nil {
				log.Error("assemble master", "error", err)
			}
			if !found || err != nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := r.pool.Exec(ctx, `UPDATE workers SET status='OFFLINE',active_tasks=0 WHERE status IN ('ONLINE','DRAINING') AND last_heartbeat_at < now()-interval '45 seconds'`); err != nil && ctx.Err() == nil {
				log.Error("reap stale workers", "error", err)
			}
		case <-n.assembly:
		}
	}
}

func (r *Repo) recoverExpired(ctx context.Context) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var t Task
	var limit int
	err = tx.QueryRow(ctx, `
 SELECT t.id,t.job_id,t.asset_id,t.org_id,t.task_type,t.attempt,t.max_attempts,j.pipeline_version
 FROM transcode_jobs j JOIN transcode_tasks t ON t.job_id=j.id
 WHERE j.execution_mode='agent' AND t.status='RUNNING' AND t.lease_expires_at<=now()
 ORDER BY t.lease_expires_at LIMIT 1 FOR UPDATE OF j,t SKIP LOCKED`).Scan(&t.ID, &t.JobID, &t.AssetID, &t.OrgID, &t.Type, &t.Attempt, &limit, &t.PipelineVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if t.Attempt >= limit {
		err = stopJob(ctx, tx, &t, "FAILED", "lease expired at attempt limit")
	} else {
		_, err = tx.Exec(ctx, `UPDATE transcode_tasks SET status='QUEUED',worker_id=NULL,lease_expires_at=NULL,progress=0 WHERE id=$1`, t.ID)
	}
	if err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// AssembleNext reserves a control-plane task. No database lock spans the S3 PUT.
func (r *Repo) AssembleNext(parent context.Context, store MasterStore) (bool, error) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	var t Task
	var w, h int
	err := r.pool.QueryRow(ctx, `
 WITH candidate AS (
 SELECT id FROM transcode_tasks WHERE task_type='ASSEMBLE' AND status='QUEUED' AND job_id IN (SELECT id FROM transcode_jobs WHERE execution_mode='agent' AND status='RUNNING')
 ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED
 ), claimed AS (
 UPDATE transcode_tasks SET status='RUNNING',attempt=attempt+1,lease_expires_at=now()+interval '60 seconds',started_at=now()
 WHERE id IN (SELECT id FROM candidate) RETURNING *
 )
 SELECT c.id,c.job_id,c.asset_id,c.attempt,j.pipeline_version,a.width,a.height
 FROM claimed c JOIN transcode_jobs j ON c.job_id=j.id JOIN media_assets a ON a.id=c.asset_id`).Scan(&t.ID, &t.JobID, &t.AssetID, &t.Attempt, &t.PipelineVersion, &w, &h)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	rows, err := r.pool.Query(ctx, `SELECT task_type,rung_name,attempt FROM transcode_tasks WHERE job_id=$1 AND status='SUCCEEDED' AND task_type IN ('ENCODE_RUNG','POSTER')`, t.JobID)
	if err != nil {
		return true, err
	}
	defer rows.Close()
	winners := map[string]string{}
	var poster *string
	for rows.Next() {
		child := t
		if err := rows.Scan(&child.Type, &child.RungName, &child.Attempt); err != nil {
			return true, err
		}
		prefix := outputPrefix(&child)
		if child.Type == TaskPoster {
			key := path.Join(prefix, "poster.webp")
			poster = &key
		} else {
			winners[child.RungName] = path.Join(prefix, "index.m3u8")
		}
	}
	if err := rows.Err(); err != nil {
		return true, err
	}
	ladder := transcode.LadderFor(h)
	master := string(transcode.BuildMasterPlaylist(ladder, w, h))
	key := transcode.MasterKey(t.AssetID.String(), t.PipelineVersion)
	var variants []map[string]any
	for _, rung := range ladder {
		variant, ok := winners[rung.Name]
		if !ok {
			return true, fmt.Errorf("missing rendition %s", rung.Name)
		}
		variants = append(variants, map[string]any{"name": rung.Name, "key": variant, "height": rung.Height, "width": rung.Width(w, h), "bandwidth": rung.PeakBandwidth()})
		rel := strings.TrimPrefix(variant, path.Dir(key)+"/")
		master = strings.Replace(master, "\n"+rung.Name+"/index.m3u8\n", "\n"+rel+"\n", 1)
	}
	data, err := json.Marshal(variants)
	if err != nil {
		return true, err
	}
	if err = store.Put(ctx, key, bytes.NewBufferString(master), int64(len(master)), "application/vnd.apple.mpegurl"); err != nil {
		return true, err
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return true, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `UPDATE transcode_tasks SET status='SUCCEEDED',progress=1,finished_at=now(),lease_expires_at=NULL
 WHERE id=$1 AND status='RUNNING' AND attempt=$2 AND lease_expires_at>clock_timestamp()`, t.ID, t.Attempt)
	if err != nil {
		return true, err
	}
	if tag.RowsAffected() != 1 {
		return true, ErrTaskStolen
	}
	if _, err = tx.Exec(ctx, `UPDATE transcode_jobs SET status='SUCCEEDED',progress=1,finished_at=now() WHERE id=$1`, t.JobID); err != nil {
		return true, err
	}
	if _, err = tx.Exec(ctx, `UPDATE media_assets SET status='READY',master_key=$2,renditions=$3,poster_key=$4,pipeline_version=$5 WHERE id=$1`, t.AssetID, key, data, poster, t.PipelineVersion); err != nil {
		return true, err
	}
	if err = terminalEvent(ctx, tx, &t, "media.transcode.completed"); err != nil {
		return true, err
	}
	return true, tx.Commit(ctx)
}
