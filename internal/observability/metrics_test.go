package observability

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestMetricsAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name, token, auth string
		want              int
	}{
		{"disabled", "", "", 404},
		{"unauthenticated", "dedicated-token", "", 401},
		{"wrong bearer", "dedicated-token", "Bearer worker-token", 401},
		{"missing scheme", "dedicated-token", "dedicated-token", 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := gin.New()
			// A nil pool also proves that denied requests never query PostgreSQL.
			Register(router, nil, tc.token, slog.Default())
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			req.Header.Set("Authorization", tc.auth)
			resp := httptest.NewRecorder()
			router.ServeHTTP(resp, req)
			if resp.Code != tc.want {
				t.Fatalf("GET /metrics = %d, want %d", resp.Code, tc.want)
			}
		})
	}
}

func TestRenderNoObservations(t *testing.T) {
	snapshot := make(map[string]*float64)
	for _, metric := range metrics {
		if _, exists := snapshot[metric.name]; exists {
			t.Fatalf("duplicate series %s", metric.name)
		}
		snapshot[metric.name] = nil
	}
	zero := 0.0
	snapshot["queued_tasks"] = &zero
	data, err := render(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"behemux_pipeline_recovery_p95_seconds NaN\n", "behemux_pipeline_queued_tasks 0\n"} {
		if !strings.Contains(string(data), line) {
			t.Errorf("missing %q", line)
		}
	}
	delete(snapshot, "worker_slots")
	if _, err = render(snapshot); err == nil {
		t.Error("incomplete snapshot was published")
	}
}
