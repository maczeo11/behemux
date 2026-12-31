// cmd/agent runs the decoupled BYO Behemux worker (behemux-agent).
//
// Unlike cmd/transcoder, this binary holds zero Postgres, NATS, or S3
// credentials: it authenticates with the control plane over HTTP, claims
// rung-level tasks, and reads/writes media solely via short-lived presigned URLs.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/platform/logger"
	"github.com/maczeo11/behemux/internal/scheduler"
)

var version = "dev"

type agentClient struct {
	baseURL  string
	token    string
	http     *http.Client
	log      *slog.Logger
	runner   *transcode.Runner
	prober   *transcode.Prober
	workDir  string
	active   atomic.Bool
	idleExit time.Duration
	draining atomic.Bool
	progress atomic.Pointer[transcode.Progress]
}

func main() {
	idle := flag.Duration("idle-exit", 0, "exit after this duration without work (0 disables)")
	grace := flag.Duration("drain-timeout", 2*time.Minute, "time to finish a claimed task after shutdown")
	flag.Parse()
	if *idle < 0 || *grace <= 0 {
		flag.Usage()
		os.Exit(2)
	}
	apiURL := strings.TrimRight(envOr("BEHEMUX_API_URL", "http://localhost:8080"), "/")
	if u, err := url.Parse(apiURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		fmt.Fprintf(os.Stderr, "invalid BEHEMUX_API_URL %q\n", apiURL)
		os.Exit(1)
	}
	if os.Getenv("APP_ENV") == "production" && !strings.HasPrefix(apiURL, "https://") {
		fmt.Fprintln(os.Stderr, "production BEHEMUX_API_URL must use HTTPS")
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
		http:    &http.Client{Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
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

	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	cl.idleExit = *idle
	var wg sync.WaitGroup
	wg.Go(func() { cl.heartbeatLoop(work, workerID, caps) })
	wg.Go(func() {
		select {
		case <-work.Done():
			return
		case <-ctx.Done():
		}
		cl.draining.Store(true)
		timer := time.AfterFunc(*grace, cancel)
		defer timer.Stop()
		cl.report(work, workerID, caps, "DRAINING")
		<-work.Done()
	})
	cl.pollLoop(ctx, work, workerID)
	cancel()
	wg.Wait()
	final, finish := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer finish()
	cl.report(final, workerID, caps, "OFFLINE")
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
		"max_concurrency": 1,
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
			status := "ONLINE"
			if a.draining.Load() {
				status = "DRAINING"
			}
			a.report(ctx, workerID, caps, status)
		}
	}
}

func (a *agentClient) report(ctx context.Context, id string, caps hostCaps, status string) {
	active := 0
	if a.active.Load() {
		active = 1
	}
	caps.refreshMemory()
	if err := a.postJSON(ctx, "/api/v1/workers/"+id+"/heartbeat", a.token, map[string]any{
		"free_ram_mb": caps.FreeRAMMB, "free_disk_mb": caps.FreeDiskMB, "active_tasks": active, "status": status,
	}, nil); err != nil && ctx.Err() == nil {
		a.log.Warn("worker heartbeat failed", "error", err)
	}
}

func (a *agentClient) pollLoop(ctx, taskCtx context.Context, workerID string) {
	lastWork := time.Now()
	for ctx.Err() == nil {
		claimCtx := ctx
		cancel := func() {}
		if a.idleExit > 0 {
			if time.Since(lastWork) >= a.idleExit {
				return
			}
			claimCtx, cancel = context.WithDeadline(ctx, lastWork.Add(a.idleExit))
		}
		var claim struct {
			Task     *scheduler.Task `json:"task"`
			InputURL string          `json:"input_url"`
		}
		err := a.postJSON(claimCtx, "/api/v1/workers/"+workerID+"/claim?wait=1", a.token, map[string]any{}, &claim)
		cancel()
		if err != nil {
			if a.idleExit > 0 && time.Since(lastWork) >= a.idleExit {
				return
			}
			if ctx.Err() != nil {
				return
			}
			a.log.Warn("claim failed", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}
		if claim.Task == nil {
			continue
		}
		a.executeTask(taskCtx, claim.Task, claim.InputURL)
		lastWork = time.Now()
	}
}

func (a *agentClient) executeTask(ctx context.Context, task *scheduler.Task, inputURL string) {
	log := a.log.With("task_id", task.ID, "type", task.Type, "rung", task.RungName)
	log.Info("claimed task", "attempt", task.Attempt)
	a.active.Store(true)
	defer a.active.Store(false)
	a.progress.Store(&transcode.Progress{})
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := a.renewTaskLease(ctx, task); err != nil {
			log.Warn("could not renew task lease", "error", err)
			cancel()
		}
	})
	defer func() { cancel(); wg.Wait() }()

	result, err := a.processTask(ctx, task, inputURL)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		log.Error("task failed", "error", strings.ReplaceAll(err.Error(), inputURL, "[input]"))
		if reportErr := a.postJSON(ctx, "/api/v1/tasks/"+task.ID.String()+"/fail", a.token, map[string]any{
			"attempt": task.Attempt, "reason": string(task.Type) + " failed",
			"retryable": true,
		}, nil); reportErr != nil {
			log.Warn("report task failure", "error", reportErr)
		}
		return
	}

	var completion struct {
		Status string `json:"status"`
	}
	if err := a.postJSON(ctx, "/api/v1/tasks/"+task.ID.String()+"/complete", a.token, map[string]any{
		"attempt": task.Attempt, "result": result,
	}, &completion); err != nil {
		log.Error("complete task failed", "error", err)
		return
	}
	log.Info("task finished", "status", completion.Status)
}

// renewTaskLease stops when processing finishes or the API refuses a renewal.
func (a *agentClient) renewTaskLease(ctx context.Context, task *scheduler.Task) error {
	route := "/api/v1/tasks/" + task.ID.String() + "/heartbeat"
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			p := a.progress.Load()
			beat, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := a.postJSON(beat, route, a.token, map[string]any{
				"attempt": task.Attempt, "progress": p.Fraction, "speed": p.Speed,
			}, nil)
			cancel()
			if err != nil {
				return err
			}
		}
	}
}

func (a *agentClient) processTask(ctx context.Context, task *scheduler.Task, inputURL string) (json.RawMessage, error) {
	if os.Getenv("APP_ENV") == "production" && !strings.HasPrefix(inputURL, "https://") {
		return nil, errors.New("production input must use HTTPS")
	}
	if task.Type == scheduler.TaskProbe {
		probe, err := a.prober.Run(ctx, inputURL)
		if err != nil {
			return nil, err
		}
		return probe.Raw, nil
	}

	// Rendered files belong to one attempt and live until upload finishes.
	if err := os.MkdirAll(a.workDir, 0o750); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(a.workDir, "task-"+task.ID.String()+"-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()

	switch task.Type {
	case scheduler.TaskPoster:
		err = a.runner.ExtractPoster(ctx, inputURL, task.DurationSecs, filepath.Join(dir, "poster.webp"))
	case scheduler.TaskEncodeRung:
		rung, ok := findRung(task.RungName)
		if !ok {
			return nil, fmt.Errorf("unknown rung %q", task.RungName)
		}
		if os.Getenv("APP_ENV") == "production" && len(task.RenditionSecret) != 32 {
			return nil, errors.New("production encode requires a rendition secret")
		}
		runner := *a.runner
		runner.RenditionSecret = task.RenditionSecret
		err = runner.RunRendition(ctx, inputURL, rung, dir, int64(task.DurationSecs*1e6), func(p transcode.Progress) {
			a.progress.Store(&p)
		})
	default:
		return nil, fmt.Errorf("unsupported task type %s", task.Type)
	}
	if err != nil {
		return nil, err
	}
	return nil, a.uploadDirPresigned(ctx, task, dir)
}

func (a *agentClient) uploadDirPresigned(ctx context.Context, task *scheduler.Task, dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	files := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			files = append(files, e.Name())
		}
	}
	var presign struct {
		URLs map[string]string `json:"urls"`
	}
	if err := a.postJSON(ctx, "/api/v1/tasks/"+task.ID.String()+"/presign-upload", a.token, map[string]any{
		"attempt": task.Attempt, "files": files,
	}, &presign); err != nil {
		return err
	}
	for _, name := range files {
		putURL := presign.URLs[name]
		if os.Getenv("APP_ENV") == "production" && !strings.HasPrefix(putURL, "https://") {
			return errors.New("production upload must use HTTPS")
		}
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
