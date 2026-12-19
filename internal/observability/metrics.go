// Package observability exposes fleet-wide, bounded-cardinality pipeline metrics.
package observability

import (
	"bytes"
	"context"
	"crypto/subtle"
	_ "embed"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed snapshot.sql
var snapshotSQL string

var metrics = []struct{ name, help string }{
	{"online_workers", "Online workers reporting within 45 seconds."},
	{"worker_slots", "Concurrent task capacity of online workers."},
	{"busy_slots", "Unexpired task leases on online workers."},
	{"worker_utilization_ratio", "Busy slots divided by online capacity."},
	{"queued_tasks", "Queued agent tasks."},
	{"oldest_queued_seconds", "Age of the oldest queued agent task."},
	{"expired_leases", "Expired agent leases awaiting recovery."},
	{"notifications_pending", "Task notifications awaiting broker confirmation."},
	{"oldest_notification_seconds", "Age of oldest unpublished task notification."},
	{"first_claims_5m", "Initial task claims in the last five minutes."},
	{"queue_p50_seconds", "Median initial queue wait for tasks claimed in the last five minutes."},
	{"queue_p95_seconds", "95th percentile initial queue wait for tasks claimed in the last five minutes."},
	{"retries_5m", "Repeat claims including recoveries in the last five minutes."},
	{"leases_expired_5m", "Recorded agent expirations in the last five minutes."},
	{"recoveries_5m", "Claims after lease expiry in the last five minutes."},
	{"recovery_p95_seconds", "95th percentile expiry-to-reclaim delay for recoveries in the last five minutes."},
	{"tasks_succeeded_5m", "Successful agent tasks in the last five minutes."},
	{"videos_ready_5m", "Agent jobs completed in the last five minutes."},
	{"videos_per_second", "Completed agent videos per second averaged over five minutes."},
	{"ready_p95_seconds", "95th percentile job creation to completion time for videos finished in the last five minutes."},
	{"jobs_failed_5m", "Failed agent jobs including rejected probes in the last five minutes."},
}

func render(values map[string]*float64) ([]byte, error) {
	var buf bytes.Buffer
	for _, m := range metrics {
		value, ok := values[m.name]
		if !ok {
			return nil, fmt.Errorf("missing pipeline metric %s", m.name)
		}
		name := "behemux_pipeline_" + m.name
		fmt.Fprintf(&buf, "# HELP %s %s\n# TYPE %s gauge\n%s ", name, m.help, name, name)
		if value == nil {
			buf.WriteString("NaN\n")
		} else {
			fmt.Fprintln(&buf, *value)
		}
	}
	return buf.Bytes(), nil
}

// Register mounts a dedicated operator endpoint. User and worker credentials
// never grant access to fleet-wide measurements.
func Register(router *gin.Engine, pool *pgxpool.Pool, token string, log *slog.Logger) {
	if token == "" {
		return
	}
	expected := []byte("Bearer " + token)
	router.GET("/metrics", func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		if subtle.ConstantTimeCompare([]byte(c.GetHeader("Authorization")), expected) != 1 {
			c.Header("WWW-Authenticate", "Bearer")
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
		defer cancel()
		var values map[string]*float64
		err := pool.QueryRow(ctx, snapshotSQL).Scan(&values)
		var body []byte
		if err == nil {
			body, err = render(values)
		}
		if err != nil {
			log.Error("pipeline metrics unavailable", "error", err)
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		c.Data(http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", body)
	})
}
