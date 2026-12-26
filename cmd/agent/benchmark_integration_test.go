//go:build integration

package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/maczeo11/behemux/internal/scheduler"
)

// Use -benchtime=1x -count=6 for independent four-video bursts. Each run
// provisions a private schema, a JetStream server and a fresh agent fleet.
func BenchmarkPipeline(b *testing.B) {
	for _, workers := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("workers_%d", workers), func(b *testing.B) {
			runBatch(b, workers, false, 2*time.Second)
		})
	}
}

// This deliberately waits for the real 60-second lease to expire.
func BenchmarkRecovery(b *testing.B) { runBatch(b, 1, true, 2*time.Second) }

// BenchmarkFastDispatch changes only the outbox polling interval relative to the two-agent baseline.
func BenchmarkFastDispatch(b *testing.B) { runBatch(b, 2, false, 250*time.Millisecond) }

func (f *pipelineFixture) startWorker(b *testing.B, i int) {
	a, route := f.newAgent(fmt.Sprintf("worker-%d", i))
	id := strings.TrimSuffix(strings.TrimPrefix(route, "/api/v1/workers/"), "/claim")
	f.wg.Go(func() { a.heartbeatLoop(f.ctx, id, hostCaps{FreeRAMMB: 2048, FreeDiskMB: 4096}) })
	f.wg.Go(func() { a.pollLoop(f.ctx, f.ctx, id) })
	select {
	case <-f.repo.empty:
	case <-time.After(5 * time.Second):
		b.Fatal("worker did not start long polling")
	}
}

func runBatch(b *testing.B, workers int, recovery bool, interval time.Duration) {
	if b.N != 1 {
		b.Fatal("run with -benchtime=1x and use -count for repetitions")
	}
	f := startPipeline(b, workers, interval)
	ctx := f.ctx
	client := &agentClient{baseURL: f.server.URL, http: f.server.Client()}
	clips := 4
	if recovery {
		clips = 1
	}
	ids := make([]string, clips)
	for i := range ids {
		var upload struct {
			ID  string `json:"asset_id"`
			URL string `json:"upload_url"`
		}
		must(b, client.postJSON(ctx, "/api/v1/uploads", "fixture", map[string]string{"content_type": "video/mp4"}, &upload))
		must(b, client.putFile(ctx, upload.URL, "../../testdata/sample_360p.mp4"))
		ids[i] = upload.ID
	}
	f.wg.Go(func() { f.repo.RunMaintenance(ctx, f.notify, f.store, f.log) })
	if !recovery {
		for i := range workers {
			f.startWorker(b, i)
		}
	}
	b.ResetTimer()
	for _, id := range ids {
		must(b, client.postJSON(ctx, "/api/v1/uploads/"+id+"/complete", "fixture", nil, nil))
	}
	if recovery {
		a, route := f.newAgent("abandoned")
		for {
			var next assignment
			must(b, a.postJSON(ctx, route, a.token, nil, &next))
			if next.Task == nil {
				b.Fatal("no rendition to abandon")
			}
			if next.Task.Type == scheduler.TaskEncodeRung {
				break
			}
			a.executeTask(ctx, next.Task, next.Input)
		}
		// No heartbeat or completion follows this claim. The standby must finish
		// other work and discover the expired rendition without manipulating SQL.
		f.startWorker(b, 0)
	}
	for {
		var ready, failed int
		must(b, f.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='READY'),
 count(*) FILTER (WHERE status IN ('FAILED','REJECTED')) FROM media_assets`).Scan(&ready, &failed))
		if failed != 0 {
			b.Fatal("pipeline failed")
		}
		if ready == clips {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	b.StopTimer()
	var elapsed, busy, queue50, queue95, ready95, failover, expiry, restored float64
	var attempts, success int
	must(b, f.pool.QueryRow(ctx, `
 WITH jobs AS (
  SELECT extract(epoch FROM max(finished_at)-min(created_at))::float8 AS elapsed,
   percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at-created_at)::float8) AS ready95
  FROM transcode_jobs
 ), work AS (
  SELECT count(*) AS attempts,count(*) FILTER (WHERE outcome='SUCCEEDED') AS successes,
   sum(extract(epoch FROM ended_at-claimed_at)) FILTER (WHERE outcome='SUCCEEDED') AS busy,
   percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM claimed_at-queued_at)::float8) FILTER (WHERE attempt=1) AS q50,
   percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM claimed_at-queued_at)::float8) FILTER (WHERE attempt=1) AS q95
  FROM task_attempts
 ), recovery AS (
  SELECT extract(epoch FROM new.claimed_at-old.claimed_at) AS failover,
   extract(epoch FROM new.claimed_at-new.previous_expiry) AS expiry,
   extract(epoch FROM j.finished_at-old.claimed_at) AS restored
  FROM task_attempts new JOIN task_attempts old ON old.task_id=new.task_id AND old.attempt=new.attempt-1
  JOIN transcode_tasks t ON t.id=new.task_id JOIN transcode_jobs j ON j.id=t.job_id
  WHERE new.previous_expiry IS NOT NULL
 )
 SELECT elapsed,ready95,attempts,successes,busy,q50,q95,
 coalesce(failover,0),coalesce(expiry,0),coalesce(restored,0)
 FROM jobs CROSS JOIN work LEFT JOIN recovery ON true`).Scan(&elapsed, &ready95, &attempts, &success, &busy, &queue50, &queue95, &failover, &expiry, &restored))
	if success != clips*4 || elapsed <= 0 || busy <= 0 || queue50 < 0 || queue95 < queue50 {
		b.Fatalf("invalid timing or incomplete batch: %d successes, %f elapsed", success, elapsed)
	}
	values := map[string]float64{"batch_s": elapsed, "queue_p50_ms": 1000 * queue50, "queue_p95_ms": 1000 * queue95, "ready_p95_s": ready95}
	if recovery {
		if attempts != success+1 || failover < 59 || expiry < 0 || restored < failover {
			b.Fatal("expected one natural lease recovery")
		}
		values["reclaim_s"] = failover
		values["post_expiry_s"] = expiry
		values["restore_s"] = restored
	} else {
		if attempts != success {
			b.Fatal("unexpected retry in clean batch")
		}
		values["videos_per_min"] = 60 * float64(clips) / elapsed
		values["util_pct"] = 100 * busy / (elapsed * float64(workers))
		values["tasks_per_s"] = float64(success) / elapsed
		if values["util_pct"] > 100.01 {
			b.Fatal("worker occupancy exceeds capacity")
		}
	}
	for metric, value := range values {
		b.ReportMetric(value, metric)
	}
	values["workers"] = float64(workers)
	values["clips"] = float64(clips)
	values["dispatch_ms"] = float64(interval.Milliseconds())
	raw, err := json.Marshal(values)
	must(b, err)
	b.Logf("PIPELINE_SAMPLE %s", raw)
}
