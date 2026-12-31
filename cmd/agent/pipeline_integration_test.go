//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/maczeo11/behemux/internal/media"
	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/observability"
	"github.com/maczeo11/behemux/internal/outbox"
	"github.com/maczeo11/behemux/internal/platform/config"
	"github.com/maczeo11/behemux/internal/platform/events"
	"github.com/maczeo11/behemux/internal/platform/httpx"
	"github.com/maczeo11/behemux/internal/platform/objectstore"
	"github.com/maczeo11/behemux/internal/scheduler"
	"github.com/maczeo11/behemux/internal/testbroker"
	"github.com/maczeo11/behemux/migrations"
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func pipelineDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://behemux:behemux@localhost:5433/behemux?sslmode=disable"
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	must(t, err)
	schema := "pipeline_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	cfg.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	must(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(t.Context(), "CREATE SCHEMA "+schema)
	must(t, err)
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	files, err := fs.Glob(migrations.FS, "*.up.sql")
	must(t, err)
	for _, file := range files {
		raw, err := migrations.FS.ReadFile(file)
		must(t, err)
		_, err = pool.Exec(t.Context(), string(raw))
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
	}
	return pool
}

// The real MinIO SDK signs URLs. A local HTTP fixture implements the subset of
// S3 needed by this test, including byte ranges for FFmpeg and signed chunk PUTs.
func pipelineStorage(t testing.TB) *objectstore.Store {
	t.Helper()
	if endpoint := os.Getenv("TEST_MINIO_ENDPOINT"); endpoint != "" {
		store, err := objectstore.New(objectstore.Config{Endpoint: endpoint, Region: "us-east-1", AccessKey: "minioadmin", SecretKey: "minioadmin"}, "behemux-originals")
		must(t, err)
		return store
	}
	var objects sync.Map
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("X-Amz-Signature") == "" && r.Header.Get("Authorization") == "" {
			http.Error(w, "unsigned", 403)
			return
		}
		w.Header().Set("ETag", `"fixture"`)
		if r.Method == http.MethodPut {
			var body io.Reader = r.Body
			if strings.Contains(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING") {
				body = httputil.NewChunkedReader(r.Body)
			}
			data, err := io.ReadAll(body)
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			objects.Store(r.URL.Path, data)
			return
		}
		data, ok := objects.Load(r.URL.Path)
		if !ok {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, r.URL.Path, time.Unix(1700000000, 0), bytes.NewReader(data.([]byte)))
	}))
	t.Cleanup(srv.Close)
	store, err := objectstore.New(objectstore.Config{Endpoint: srv.URL, Region: "us-east-1", AccessKey: "fixture", SecretKey: "fixture-secret"}, "videos")
	must(t, err)
	return store
}

type watchedRepo struct {
	*scheduler.Repo
	empty chan struct{}
}

func (r watchedRepo) ClaimTask(ctx context.Context, w *scheduler.Worker, ttl time.Duration) (*scheduler.Task, error) {
	task, err := r.Repo.ClaimTask(ctx, w, ttl)
	if task == nil && err == nil {
		select {
		case r.empty <- struct{}{}:
		default:
		}
	}
	return task, err
}

type assignment struct {
	Task  *scheduler.Task `json:"task"`
	Input string          `json:"input_url"`
}

type pipelineFixture struct {
	ctx      context.Context
	pool     *pgxpool.Pool
	repo     watchedRepo
	notify   *scheduler.Notifications
	store    *objectstore.Store
	server   *httptest.Server
	newAgent func(string) (*agentClient, string)
	sql      func(string, ...any)
	wg       *sync.WaitGroup
	log      *slog.Logger
}

func startPipeline(t testing.TB, slots int, dispatchInterval time.Duration) *pipelineFixture {
	return startConfiguredPipeline(t, slots, dispatchInterval, nil)
}
func startConfiguredPipeline(t testing.TB, slots int, dispatchInterval time.Duration, master []byte) *pipelineFixture {
	t.Helper()
	pool := pipelineDB(t)
	store := pipelineStorage(t)
	broker := testbroker.Start(t)
	js := broker.Connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	cfg := config.NATS{Stream: "PIPELINE", MaxBytes: 1 << 20, MaxAge: time.Hour, Replicas: 1}
	must(t, events.Provision(ctx, js, cfg))
	user, org := uuid.New(), uuid.New()
	sql := func(query string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, query, args...)
		must(t, err)
	}
	sql("INSERT INTO users(id,email,password_hash,display_name) VALUES($1,'test@example.org','','test')", user)
	sql("INSERT INTO orgs(id,name,slug,max_concurrent_tasks) VALUES($1,'Test','test',$2)", org, slots)
	upload := media.NewUploadStore(pool, store)
	h := media.NewHandler(upload)
	playback := media.NewPlaybackHandler(upload)
	repo := watchedRepo{scheduler.NewRepo(pool), make(chan struct{}, slots)}
	notify := scheduler.NewNotifications()
	gw := scheduler.NewHandler(repo, store)
	gw.Notifications = notify
	gw.HLSMaster = master
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	router := gin.New()
	router.Use(httpx.Middleware(log))
	observability.Register(router, pool, testMetricsToken, log)
	api := router.Group("/api/v1", func(c *gin.Context) { httpx.SetCallerID(c, user); httpx.SetOrgID(c, org) })
	api.POST("/uploads", h.Presign)
	api.POST("/uploads/:id/complete", h.Complete)
	api.GET("/videos/:id", playback.Status)
	if len(master) > 0 {
		playback.EnableEncryption(master, false)
		api.GET("/videos/:id/variants/:rung/keys/:key", playback.Key)
	}
	api.GET("/videos/:id/master.m3u8", playback.Master)
	api.GET("/videos/:id/variants/:rung/index.m3u8", playback.Variant)
	api.POST("/workers/register", gw.Register)
	worker := router.Group("/api/v1", scheduler.WorkerAuthMiddleware(repo))
	worker.POST("/workers/:id/heartbeat", gw.Heartbeat)
	worker.POST("/workers/:id/claim", gw.Claim)
	worker.POST("/tasks/:id/heartbeat", gw.HeartbeatTask)
	worker.POST("/tasks/:id/complete", gw.CompleteTask)
	worker.POST("/tasks/:id/fail", gw.FailTask)
	worker.POST("/tasks/:id/presign-upload", gw.PresignUpload)
	server := httptest.NewUnstartedServer(router)
	server.Config.BaseContext = func(net.Listener) context.Context { return ctx }
	server.Start()
	t.Cleanup(server.Close)
	newAgent := func(name string) (*agentClient, string) {
		a := &agentClient{baseURL: server.URL, http: &http.Client{Timeout: 45 * time.Second}, log: log, runner: transcode.NewRunner(""), prober: transcode.NewProber(""), workDir: t.TempDir()}
		id, token, err := a.register(ctx, "fixture", name, hostCaps{Arch: "amd64", CPUCores: 2, RAMMB: 2048, FreeRAMMB: 2048, FreeDiskMB: 4096, Encoders: []string{"libx264"}})
		must(t, err)
		a.token = token
		return a, "/api/v1/workers/" + id + "/claim"
	}
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	wg.Go(func() {
		if err := notify.Listen(ctx, js, cfg.Stream, log); err != nil && ctx.Err() == nil {
			t.Error(err)
		}
	})
	dispatcher := outbox.New(&outbox.PGStore{Pool: pool}, &outbox.JetStreamPublisher{JS: js}, events.Prefix, 100, dispatchInterval, log)
	wg.Go(func() {
		if err := dispatcher.Run(ctx); err != nil {
			t.Error(err)
		}
	})
	stream, err := js.Stream(ctx, cfg.Stream)
	must(t, err)
	for {
		info, err := stream.Info(ctx)
		must(t, err)
		if info.State.Consumers > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	return &pipelineFixture{ctx: ctx, pool: pool, repo: repo, store: store, notify: notify, server: server, newAgent: newAgent, sql: sql, wg: &wg, log: log}
}

func TestAgentPipelineRecovery(t *testing.T) {
	runRecovery(t, nil)
}
func TestEncryptedAgentRecovery(t *testing.T) {
	runRecovery(t, bytes.Repeat([]byte{17}, 32))
}
func runRecovery(t *testing.T, root []byte) {
	f := startConfiguredPipeline(t, 1, 50*time.Millisecond, root)
	ctx, pool, repo, notify, store, server, sql, wg, log := f.ctx, f.pool, f.repo, f.notify, f.store, f.server, f.sql, f.wg, f.log
	a, routeA := f.newAgent("first")
	b, routeB := f.newAgent("replacement")
	var uploadInfo struct {
		ID  string `json:"asset_id"`
		URL string `json:"upload_url"`
	}
	must(t, a.postJSON(ctx, "/api/v1/uploads", "fixture", map[string]string{"content_type": "video/mp4"}, &uploadInfo))
	must(t, a.putFile(ctx, uploadInfo.URL, "../../testdata/sample_360p.mp4"))
	var probe assignment
	woke := make(chan error, 1)
	wg.Go(func() { woke <- a.postJSON(ctx, routeA+"?wait=1", a.token, nil, &probe) })
	select {
	case <-repo.empty:
	case err := <-woke:
		t.Fatalf("claim returned early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for range 2 {
		must(t, a.postJSON(ctx, "/api/v1/uploads/"+uploadInfo.ID+"/complete", "fixture", nil, nil))
	}
	select {
	case err := <-woke:
		must(t, err)
	case <-time.After(8 * time.Second):
		t.Fatal("JetStream did not wake the long poll")
	}
	if probe.Task == nil || probe.Task.Type != scheduler.TaskProbe {
		t.Fatalf("first claim=%+v, want PROBE", probe)
	}
	if direct, err := media.NewJobRepo(pool).Claim(ctx, "legacy", time.Minute); err != nil || direct != nil {
		t.Fatalf("direct claim=%v,%v", direct, err)
	}
	a.executeTask(ctx, probe.Task, probe.Input)
	claim := func(c *agentClient, route string) assignment {
		t.Helper()
		var got assignment
		must(t, c.postJSON(ctx, route, c.token, nil, &got))
		if got.Task == nil {
			t.Fatal("expected queued task")
		}
		return got
	}
	lost := claim(a, routeA)
	if lost.Task.Type == scheduler.TaskPoster {
		a.executeTask(ctx, lost.Task, lost.Input)
		lost = claim(a, routeA)
	}
	if lost.Task.Type != scheduler.TaskEncodeRung {
		t.Fatalf("wanted a rendition, got %+v", lost)
	}
	var blocked assignment
	must(t, b.postJSON(ctx, routeB, b.token, nil, &blocked))
	assertMetrics(t, f, map[string]float64{"online_workers": 2, "worker_slots": 2, "busy_slots": 1, "worker_utilization_ratio": 0.5, "videos_ready_5m": 0})
	if blocked.Task != nil {
		t.Fatal("second worker exceeded organization quota")
	}
	taskRoute := "/api/v1/tasks/" + lost.Task.ID.String()
	var stale struct {
		URLs map[string]string `json:"urls"`
	}
	must(t, a.postJSON(ctx, taskRoute+"/presign-upload", a.token, map[string]any{"attempt": 1, "files": []string{"index.m3u8"}}, &stale))
	// Simulate power loss after obtaining a URL. Advance the DB deadline without sleeping.
	sql("UPDATE transcode_tasks SET lease_expires_at=now()-interval '1 second' WHERE id=$1", lost.Task.ID)
	replacement := claim(b, routeB)
	if replacement.Task.ID != lost.Task.ID || replacement.Task.Attempt != 2 {
		t.Fatalf("reclaimed %+v, want same task attempt 2", replacement.Task)
	}
	for _, endpoint := range []string{"heartbeat", "presign-upload", "complete", "fail"} {
		err := a.postJSON(ctx, taskRoute+"/"+endpoint, a.token, map[string]any{"attempt": 1, "files": []string{"index.m3u8"}}, nil)
		if err == nil || !strings.Contains(err.Error(), "409") {
			t.Fatalf("stale %s=%v, want 409", endpoint, err)
		}
	}
	if len(root) > 0 && (len(replacement.Task.RenditionSecret) != 32 || bytes.Equal(lost.Task.RenditionSecret, replacement.Task.RenditionSecret)) {
		t.Fatal("expected distinct per-attempt secrets")
	}
	b.executeTask(ctx, replacement.Task, replacement.Input)
	must(t, a.putFile(ctx, stale.URLs["index.m3u8"], "../../testdata/sample_360p.mp4"))
	for range 2 {
		var next assignment
		must(t, b.postJSON(ctx, routeB, b.token, nil, &next))
		if next.Task == nil {
			break
		}
		b.executeTask(ctx, next.Task, next.Input)
	}
	wg.Go(func() { repo.RunMaintenance(ctx, notify, store, log) })
	wait, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	for {
		var status string
		must(t, pool.QueryRow(wait, "SELECT status FROM media_assets WHERE id=$1", uploadInfo.ID).Scan(&status))
		if status == "READY" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if more, err := repo.AssembleNext(ctx, store); err != nil || more {
		t.Fatalf("duplicate assembly=%t,%v", more, err)
	}
	assertMetrics(t, f, map[string]float64{"busy_slots": 0, "worker_utilization_ratio": 0, "queued_tasks": 0, "videos_ready_5m": 1, "first_claims_5m": 4, "tasks_succeeded_5m": 4, "recoveries_5m": 1, "retries_5m": 1, "leases_expired_5m": 1, "videos_per_second": 1.0 / 300})
	base := server.URL + "/api/v1/videos/" + uploadInfo.ID
	jar, err := cookiejar.New(nil)
	must(t, err)
	client := &http.Client{Jar: jar}
	get := func(url string) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		must(t, err)
		resp, err := client.Do(req)
		must(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		must(t, err)
		if resp.StatusCode != 200 {
			t.Fatalf("GET %s: %d %s", url, resp.StatusCode, body)
		}
		return body
	}
	var state struct {
		Status   string
		Progress float64
	}
	must(t, json.Unmarshal(get(base), &state))
	if state.Status != "READY" || state.Progress != 1 {
		t.Fatalf("video state=%+v", state)
	}
	master := string(get(base + "/master.m3u8"))
	// The test router supplies fixture identity on manifest requests.
	args := []string{"-nostdin", "-v", "error", "-xerror"}
	if len(root) > 0 {
		u, err := url.Parse(base + "/master.m3u8")
		must(t, err)
		cookies := jar.Cookies(u)
		if len(cookies) != 1 {
			t.Fatal("missing playback cookie")
		}
		args = append(args, "-cookies", cookies[0].String()+"; path=/api/v1/videos/; domain="+u.Hostname()+";")
	}
	args = append(args, "-i", base+"/master.m3u8", "-map", "0:v:0", "-frames:v", "5", "-f", "null", "-")
	decode := exec.CommandContext(ctx, "ffmpeg", args...)
	if out, err := decode.CombinedOutput(); err != nil {
		t.Fatalf("decode served HLS: %v %s", err, out)
	}
	for _, name := range []string{"360p", "240p"} {
		ref := "variants/" + name + "/index.m3u8"
		if !strings.Contains(master, ref) {
			t.Fatalf("missing %s in %s", ref, master)
		}
		variant := string(get(base + "/" + ref))
		if name == lost.Task.RungName && !strings.Contains(variant, "/attempt-2/") {
			t.Errorf("stale output selected: %s", variant)
		}
		if len(root) > 0 {
			id, err := transcode.PlaylistKey([]byte(variant))
			must(t, err)
			key := get(base + "/variants/" + name + "/keys/" + id)
			if len(key) != 16 {
				t.Fatal("invalid key length")
			}
		}
		segments := 0
		for _, line := range strings.Split(variant, "\n") {
			if !strings.HasPrefix(line, "http") {
				continue
			}
			data := get(line)
			if len(data) < 188 || (len(root) == 0 && data[0] != 0x47) || (len(root) > 0 && len(data)%16 != 0) {
				t.Fatalf("bad transport stream for %s", name)
			}
			segments++
		}
		if segments == 0 {
			t.Fatalf("no signed segments in %s", variant)
		}
	}
}

// Exercise the same worker ID reclaiming a lease. A worker-ID-only fence
// would accept a late completion from the first process in this scenario.
func TestAttemptFencingAndRetryBudget(t *testing.T) {
	pool := pipelineDB(t)
	ctx := t.Context()
	repo := scheduler.NewRepo(pool)
	user, asset, job, id := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		must(t, err)
	}
	exec("INSERT INTO users(id,email,password_hash,display_name) VALUES($1,'user@example.org','','user')", user)
	exec("INSERT INTO media_assets(id,owner_id,storage_key,content_type,status) VALUES($1,$2,'file','video/mp4','PROBING')", asset, user)
	exec("INSERT INTO transcode_jobs(id,asset_id,execution_mode) VALUES($1,$2,'agent')", job, asset)
	exec("INSERT INTO transcode_tasks(id,job_id,asset_id,task_type,max_attempts) VALUES($1,$2,$3,'PROBE',3)", id, job, asset)
	register := func(owner uuid.UUID) *scheduler.Worker {
		w, _, err := repo.RegisterWorker(ctx, scheduler.RegisterWorkerInput{OwnerID: &owner, Name: "agent", Arch: "amd64", CPUCores: 2, RAMMB: 2048, FreeRAMMB: 2048, FreeDiskMB: 4096, MaxConcurrency: 1})
		must(t, err)
		return w
	}
	other := uuid.New()
	exec("INSERT INTO users(id,email,password_hash,display_name) VALUES($1,'other@example.org','','other')", other)
	if task, err := repo.ClaimTask(ctx, register(other), time.Minute); task != nil || err != nil {
		t.Fatalf("cross-owner claim = %v, %v", task, err)
	}
	w := register(user)
	claim := func(attempt int) {
		t.Helper()
		got, err := repo.ClaimTask(ctx, w, time.Minute)
		must(t, err)
		if got == nil || got.ID != id || got.Attempt != attempt {
			t.Fatalf("claim=%+v want attempt %d", got, attempt)
		}
	}
	claim(1)
	exec("UPDATE transcode_tasks SET lease_expires_at=now()-interval '1 second'")
	if ok, err := repo.HeartbeatTask(ctx, id, w.ID, 1, time.Minute, 0, 0); ok || err != nil {
		t.Fatalf("expired heartbeat=%t %v", ok, err)
	}
	claim(2)
	if _, err := repo.CompleteTask(ctx, id, w.ID, 1, nil); !errors.Is(err, scheduler.ErrTaskStolen) {
		t.Fatalf("stale completion = %v", err)
	}
	if err := repo.FailTask(ctx, id, w.ID, 1, "late", true); !errors.Is(err, scheduler.ErrTaskStolen) {
		t.Fatalf("stale failure = %v", err)
	}
	must(t, repo.FailTask(ctx, id, w.ID, 2, "interrupted", true))
	claim(3)
	exec("UPDATE transcode_tasks SET lease_expires_at=now()-interval '1 second'")
	// Simulate an API restart with no NATS connection. The maintenance sweep
	// must close an abandoned final attempt even if no other worker arrives.
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		repo.RunMaintenance(bounded, scheduler.NewNotifications(), pipelineStorageForSweep{}, slog.Default())
	}()
	defer func() { cancel(); <-done }()
	for {
		var status string
		must(t, pool.QueryRow(bounded, "SELECT status FROM media_assets WHERE id=$1", asset).Scan(&status))
		if status == "FAILED" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	var count int
	must(t, pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE event_type='media.transcode.failed'").Scan(&count))
	if count != 1 {
		t.Fatalf("terminal events=%d want 1", count)
	}
	cancel()
	<-done

	// No broker or dispatcher is running. The database still supplies new work.
	invalid := uuid.New()
	exec("INSERT INTO media_assets(id,owner_id,storage_key,content_type,status) VALUES($1,$2,'invalid','video/mp4','PROBING')", invalid, user)
	job = uuid.New()
	exec("INSERT INTO transcode_jobs(id,asset_id,execution_mode) VALUES($1,$2,'agent')", job, invalid)
	exec("INSERT INTO transcode_tasks(id,job_id,asset_id,task_type) VALUES(gen_random_uuid(),$1,$2,'PROBE')", job, invalid)
	bad, err := repo.ClaimTask(ctx, w, time.Minute)
	if err != nil || bad == nil {
		t.Fatalf("offline claim: %+v, %v", bad, err)
	}
	if _, err = repo.CompleteTask(ctx, bad.ID, w.ID, bad.Attempt, []byte(`{"streams":[]}`)); !errors.Is(err, scheduler.ErrRejected) {
		t.Fatalf("invalid source: %v", err)
	}
	var rejected bool
	must(t, pool.QueryRow(ctx, `SELECT status='REJECTED' AND NOT EXISTS(SELECT 1 FROM transcode_tasks WHERE asset_id=$1 AND task_type<>'PROBE') FROM media_assets WHERE id=$1`, invalid).Scan(&rejected))
	if !rejected {
		t.Fatal("invalid probe did not terminate before fan-out")
	}
}

type pipelineStorageForSweep struct{}

func (pipelineStorageForSweep) Put(context.Context, string, io.Reader, int64, string) error {
	return errors.New("unexpected assembly")
}

func TestConcurrentFinalCompletions(t *testing.T) {
	pool := pipelineDB(t)
	ctx := t.Context()
	repo := scheduler.NewRepo(pool)
	user, asset, job := uuid.New(), uuid.New(), uuid.New()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		must(t, err)
	}
	exec("INSERT INTO users(id,email,password_hash,display_name) VALUES($1,'user@example.org','','user')", user)
	exec("INSERT INTO media_assets(id,owner_id,storage_key,content_type,status,width,height) VALUES($1,$2,'file','video/mp4','TRANSCODING',640,360)", asset, user)
	exec("INSERT INTO transcode_jobs(id,asset_id,execution_mode) VALUES($1,$2,'agent')", job, asset)
	w, _, err := repo.RegisterWorker(ctx, scheduler.RegisterWorkerInput{OwnerID: &user, Name: "agent", Arch: "amd64", CPUCores: 2, RAMMB: 2048, FreeRAMMB: 2048, FreeDiskMB: 4096, MaxConcurrency: 2})
	must(t, err)
	ids := []uuid.UUID{uuid.New(), uuid.New()}
	for i, name := range []string{"240p", "360p"} {
		exec(`INSERT INTO transcode_tasks(id,job_id,asset_id,worker_id,task_type,rung_name,attempt,status,lease_expires_at)
 VALUES($1,$2,$3,$4,'ENCODE_RUNG',$5,1,'RUNNING',now()+interval '1 minute')`, ids[i], job, asset, w.ID, name)
	}
	type result struct {
		ready bool
		err   error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, id := range ids {
		go func() { <-start; ready, err := repo.CompleteTask(ctx, id, w.ID, 1, nil); results <- result{ready, err} }()
	}
	close(start)
	ready := 0
	for range ids {
		res := <-results
		if res.err != nil {
			t.Error(res.err)
		}
		if res.ready {
			ready++
		}
	}
	var count int
	must(t, pool.QueryRow(ctx, "SELECT count(*) FROM transcode_tasks WHERE task_type='ASSEMBLE'").Scan(&count))
	if count != 1 || ready != 1 {
		t.Fatalf("assembly tasks=%d decisions=%d want one each", count, ready)
	}
}

const testMetricsToken = "test-only-metrics-bearer-for-agent-fixture"

func assertMetrics(t *testing.T, f *pipelineFixture, want map[string]float64) {
	t.Helper()
	req, err := http.NewRequestWithContext(f.ctx, http.MethodGet, f.server.URL+"/metrics", nil)
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+testMetricsToken)
	resp, err := f.server.Client().Do(req)
	must(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	must(t, err)
	if resp.StatusCode != 200 {
		t.Fatalf("scrape status=%d: %s", resp.StatusCode, body)
	}
	got := map[string]float64{}
	for _, line := range strings.Split(string(body), "\n") {
		if !strings.HasPrefix(line, "behemux_pipeline_") {
			continue
		}
		key, num, _ := strings.Cut(strings.TrimPrefix(line, "behemux_pipeline_"), " ")
		value, err := strconv.ParseFloat(num, 64)
		must(t, err)
		got[key] = value
	}
	for key, value := range want {
		if v, ok := got[key]; !ok || math.IsNaN(v) || math.Abs(v-value) > 1e-9 {
			t.Errorf("%s=%v present=%v want %g", key, v, ok, value)
		}
	}
	if got["queue_p95_seconds"] < got["queue_p50_seconds"] || got["queue_p50_seconds"] < 0 {
		t.Fatalf("invalid queue latency %v", got)
	}
}
