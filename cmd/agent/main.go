// cmd/agent runs the decoupled BYO Behemux worker (behemux-agent).
//
// Unlike cmd/transcoder, this binary holds zero Postgres, Kafka, or S3
// credentials: it authenticates with the control plane over HTTP, claims
// rung-level tasks, and reads/writes media solely via short-lived presigned URLs.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/platform/logger"
	"github.com/maczeo11/behemux/internal/scheduler"
)

var version = "dev"

type agentClient struct {
	baseURL string
	token   string
	http    *http.Client
	log     *slog.Logger
	runner  *transcode.Runner
	prober  *transcode.Prober
	workDir string
}

func main() {
	apiURL := strings.TrimRight(envOr("BEHEMUX_API_URL", "http://localhost:8080"), "/")
	if u, err := url.Parse(apiURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		fmt.Fprintf(os.Stderr, "invalid BEHEMUX_API_URL %q\n", apiURL)
		os.Exit(1)
	}
	workerToken := os.Getenv("BEHEMUX_WORKER_TOKEN")
	workerID := os.Getenv("BEHEMUX_WORKER_ID")
	apiKey := os.Getenv("BEHEMUX_API_KEY")
	workDir := envOr("BEHEMUX_WORK_DIR", filepath.Join(os.TempDir(), "behemux-agent"))
	ffmpegPath := os.Getenv("FFMPEG_PATH")
	ffprobePath := os.Getenv("FFPROBE_PATH")

	log := logger.New(envOr("APP_ENV", "development"), "behemux-agent", version)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	caps := detectHostCaps(ctx, ffmpegPath)
	cl := &agentClient{
		baseURL: apiURL,
		token:   workerToken,
		http:    &http.Client{Timeout: 60 * time.Second},
		log:     log,
		runner:  transcode.NewRunner(ffmpegPath),
		prober:  transcode.NewProber(ffprobePath),
		workDir: workDir,
	}

	if cl.token == "" || workerID == "" {
		if apiKey == "" {
			log.Error("set BEHEMUX_WORKER_TOKEN+BEHEMUX_WORKER_ID or BEHEMUX_API_KEY to auto-register")
			os.Exit(1)
		}
		host, _ := os.Hostname()
		id, tok, err := cl.register(ctx, apiKey, envOr("BEHEMUX_WORKER_NAME", host), caps)
		if err != nil {
			log.Error("worker registration failed", "error", err)
			os.Exit(1)
		}
		workerID = id
		cl.token = tok
		log.Info("registered worker", "worker_id", workerID, "arch", caps.Arch, "encoders", caps.Encoders)
	}

	go cl.heartbeatLoop(ctx, workerID, caps)
	cl.pollLoop(ctx, workerID)
}

func (a *agentClient) register(ctx context.Context, apiKey, name string, caps hostCaps) (string, string, error) {
	payload := map[string]any{
		"name":            name,
		"arch":            caps.Arch,
		"cpu_cores":       caps.CPUCores,
		"ram_mb":          caps.RAMMB,
		"free_ram_mb":     caps.FreeRAMMB,
		"free_disk_mb":    caps.FreeDiskMB,
		"encoders":        caps.Encoders,
		"max_concurrency": max(1, caps.CPUCores/2),
		"cost_tier":       envOr("BEHEMUX_COST_TIER", "local"),
	}
	var resp struct {
		Worker struct {
			ID string `json:"id"`
		} `json:"worker"`
		Token string `json:"token"`
	}
	if err := a.postJSON(ctx, "/api/v1/workers/register", apiKey, payload, &resp); err != nil {
		return "", "", err
	}
	return resp.Worker.ID, resp.Token, nil
}

func (a *agentClient) heartbeatLoop(ctx context.Context, workerID string, caps hostCaps) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = a.postJSON(ctx, "/api/v1/workers/"+workerID+"/heartbeat", a.token, map[string]any{
				"free_ram_mb":  caps.FreeRAMMB,
				"free_disk_mb": caps.FreeDiskMB,
				"active_tasks": 0,
				"status":       "ONLINE",
			}, nil)
		}
	}
}

func (a *agentClient) pollLoop(ctx context.Context, workerID string) {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			a.log.Info("agent stopping")
			return
		case <-t.C:
			var claim struct {
				Task     *scheduler.Task `json:"task"`
				InputURL string          `json:"input_url"`
			}
			if err := a.postJSON(ctx, "/api/v1/workers/"+workerID+"/claim", a.token, map[string]any{}, &claim); err != nil {
				a.log.Warn("claim failed", "error", err)
				continue
			}
			if claim.Task == nil {
				continue
			}
			a.executeTask(ctx, claim.Task, claim.InputURL)
		}
	}
}

func (a *agentClient) executeTask(ctx context.Context, task *scheduler.Task, inputURL string) {
	log := a.log.With("task_id", task.ID, "type", task.Type, "rung", task.RungName)
	log.Info("claimed task")

	var err error
	var result json.RawMessage
	switch task.Type {
	case scheduler.TaskProbe:
		var pr *transcode.Probe
		pr, err = a.prober.Run(ctx, inputURL)
		if err == nil {
			result = pr.Raw
		}
	case scheduler.TaskEncodeRung:
		err = a.runEncodeRung(ctx, task, inputURL)
	case scheduler.TaskPoster:
		err = a.runPoster(ctx, task, inputURL)
	default:
		err = fmt.Errorf("unsupported task type %s", task.Type)
	}

	if err != nil {
		log.Error("task failed", "error", err)
		_ = a.postJSON(ctx, "/api/v1/tasks/"+task.ID.String()+"/fail", a.token, map[string]any{
			"reason":    err.Error(),
			"retryable": true,
		}, nil)
		return
	}

	if err := a.postJSON(ctx, "/api/v1/tasks/"+task.ID.String()+"/complete", a.token, map[string]any{
		"result": result,
	}, nil); err != nil {
		log.Error("complete task failed", "error", err)
		return
	}
	log.Info("task succeeded")
}

func (a *agentClient) runEncodeRung(ctx context.Context, task *scheduler.Task, inputURL string) error {
	rung, ok := findRung(task.RungName)
	if !ok {
		return fmt.Errorf("unknown rung %q", task.RungName)
	}
	dir, err := os.MkdirTemp(a.workDir, "task-"+task.ID.String()+"-")
	if err != nil {
		if mkErr := os.MkdirAll(a.workDir, 0o750); mkErr != nil {
			return mkErr
		}
		if dir, err = os.MkdirTemp(a.workDir, "task-"+task.ID.String()+"-"); err != nil {
			return err
		}
	}
	defer func() { _ = os.RemoveAll(dir) }()

	if err := a.runner.RunRendition(ctx, inputURL, rung, dir, 0, func(p transcode.Progress) {
		_ = a.postJSON(ctx, "/api/v1/tasks/"+task.ID.String()+"/heartbeat", a.token, map[string]any{
			"progress": p.Fraction,
			"speed":    p.Speed,
		}, nil)
	}); err != nil {
		return err
	}
	return a.uploadDirPresigned(ctx, task.ID.String(), dir)
}

func (a *agentClient) runPoster(ctx context.Context, task *scheduler.Task, inputURL string) error {
	if err := os.MkdirAll(a.workDir, 0o750); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(a.workDir, "poster-"+task.ID.String()+"-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	posterPath := filepath.Join(dir, "poster.webp")
	if err := a.runner.ExtractPoster(ctx, inputURL, 10, posterPath); err != nil {
		return err
	}
	return a.uploadDirPresigned(ctx, task.ID.String(), dir)
}

func (a *agentClient) uploadDirPresigned(ctx context.Context, taskID, dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() {
			files = append(files, e.Name())
		}
	}
	var presign struct {
		URLs map[string]string `json:"urls"`
	}
	if err := a.postJSON(ctx, "/api/v1/tasks/"+taskID+"/presign-upload", a.token, map[string]any{
		"files": files,
	}, &presign); err != nil {
		return err
	}
	for _, name := range files {
		putURL := presign.URLs[name]
		if putURL == "" {
			return fmt.Errorf("missing presigned PUT URL for %s", name)
		}
		if err := a.putFile(ctx, putURL, filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
}

func (a *agentClient) putFile(ctx context.Context, putURL, localPath string) error {
	f, err := os.Open(filepath.Clean(localPath)) //nolint:gosec // localPath is inside agent scratch directory
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, f)
	if err != nil {
		return err
	}
	req.ContentLength = st.Size()
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("upload %s: status %d", filepath.Base(localPath), resp.StatusCode)
	}
	return nil
}

func (a *agentClient) postJSON(ctx context.Context, route, bearer string, body any, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+route, bytes.NewReader(raw)) //nolint:gosec // baseURL is validated operator config; route is an internal API path
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := a.http.Do(req) //nolint:gosec // target is validated BEHEMUX_API_URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("POST %s: status %d: %s", route, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func findRung(name string) (transcode.Rung, bool) {
	for _, r := range transcode.LadderFor(1080) {
		if r.Name == name {
			return r, true
		}
	}
	return transcode.Rung{}, false
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
