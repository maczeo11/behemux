package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/maczeo11/behemux/internal/platform/httpx"
)

func init() { gin.SetMode(gin.TestMode) }

func TestScore_CapabilityCostAndFairness(t *testing.T) {
	armWorker := Worker{
		ID: uuid.New(), Arch: "arm64", FreeRAMMB: 512, FreeDiskMB: 2048,
		Encoders: []string{"libx264"}, MaxConcurrency: 2, ActiveTasks: 0,
		CostTier: CostLocal, Status: "ONLINE",
	}
	amdWorker := Worker{
		ID: uuid.New(), Arch: "amd64", FreeRAMMB: 2048, FreeDiskMB: 4096,
		Encoders: []string{"libx264"}, MaxConcurrency: 4, ActiveTasks: 0,
		CostTier: CostLocal, Status: "ONLINE",
	}
	serverless := Worker{
		ID: uuid.New(), Arch: "amd64", FreeRAMMB: 4096, FreeDiskMB: 4096,
		Encoders: []string{"libx264"}, MaxConcurrency: 10, ActiveTasks: 0,
		CostTier: CostServerless, Status: "ONLINE",
	}

	task1080 := Task{Type: TaskEncodeRung, RungName: "1080p", RequiredRAMMB: 1024, PreferredArch: "amd64"}
	task360 := Task{Type: TaskEncodeRung, RungName: "360p", RequiredRAMMB: 256, PreferredArch: "arm64"}

	if _, ok := Score(armWorker, task1080, 0, 8); ok {
		t.Fatal("512MB arm worker must not be eligible for 1024MB 1080p task")
	}

	sAMD, ok := Score(amdWorker, task1080, 0, 8)
	if !ok {
		t.Fatal("amdWorker should be eligible for 1080p")
	}
	sBurst, ok := Score(serverless, task1080, 0, 8)
	if !ok {
		t.Fatal("serverless should be eligible for 1080p")
	}
	if sAMD <= sBurst {
		t.Fatalf("local amd64 (%v) should outrank serverless (%v) when idle", sAMD, sBurst)
	}

	sARM360, ok := Score(armWorker, task360, 0, 8)
	if !ok {
		t.Fatal("armWorker should be eligible for 360p")
	}
	sAMD360, _ := Score(amdWorker, task360, 0, 8)
	if sARM360 <= sAMD360 {
		t.Fatalf("arm64 (%v) should outrank amd64 (%v) for arm64-preferred 360p task", sARM360, sAMD360)
	}

	if _, ok := Score(amdWorker, task1080, 8, 8); ok {
		t.Fatal("org at max_concurrent_tasks should be throttled")
	}
}

func TestEligible_OrgIsolation(t *testing.T) {
	orgA := uuid.New()
	orgB := uuid.New()
	w := Worker{
		ID: uuid.New(), OrgID: &orgA, Arch: "amd64", FreeRAMMB: 2048, FreeDiskMB: 2048,
		MaxConcurrency: 2, Status: "ONLINE",
	}
	if Eligible(w, Task{OrgID: &orgB, RequiredRAMMB: 256}) {
		t.Fatal("orgA worker must not claim orgB task")
	}
	if !Eligible(w, Task{OrgID: &orgA, RequiredRAMMB: 256}) {
		t.Fatal("orgA worker should claim orgA task")
	}
}

type fakeStore struct {
	worker *Worker
	task   *Task
	stolen bool
}

func (f *fakeStore) RegisterWorker(_ context.Context, in RegisterWorkerInput) (*Worker, string, error) {
	f.worker = &Worker{ID: uuid.New(), Name: in.Name, Arch: in.Arch, CPUCores: in.CPUCores, RAMMB: in.RAMMB, Status: "ONLINE"}
	return f.worker, "bm_wrk_testtoken", nil
}
func (f *fakeStore) LookupWorkerByToken(_ context.Context, _ string) (*Worker, error) {
	return f.worker, nil
}
func (f *fakeStore) HeartbeatWorker(_ context.Context, _ uuid.UUID, _ int, _ int64, _ int, _ string) error {
	return nil
}
func (f *fakeStore) ClaimTask(_ context.Context, _ *Worker, _ time.Duration) (*Task, error) {
	return f.task, nil
}
func (f *fakeStore) HeartbeatTask(_ context.Context, _, _ uuid.UUID, _ int, _ time.Duration, _, _ float64) (bool, error) {
	return !f.stolen, nil
}
func (f *fakeStore) GetOwnedRunningTask(_ context.Context, _, _ uuid.UUID, _ int) (*Task, error) {
	if f.stolen {
		return nil, ErrTaskStolen
	}
	return f.task, nil
}
func (f *fakeStore) CompleteTask(_ context.Context, _, _ uuid.UUID, _ int, _ []byte) (bool, error) {
	if f.stolen {
		return false, ErrTaskStolen
	}
	return true, nil
}
func (f *fakeStore) FailTask(_ context.Context, _, _ uuid.UUID, _ int, _ string, _ bool) error {
	if f.stolen {
		return ErrTaskStolen
	}
	return nil
}

type fakePresigner struct{}

func (fakePresigner) Get(context.Context, string) (io.ReadCloser, error) { return nil, ErrTaskStolen }
func (fakePresigner) Stat(context.Context, string) (int64, string, error) {
	return 0, "", ErrTaskStolen
}

func (fakePresigner) PresignedGetPublic(_ context.Context, key string, _ time.Duration) (string, error) {
	return "https://s3.test/" + key, nil
}
func (fakePresigner) PresignedPut(_ context.Context, key string, _ time.Duration) (string, error) {
	return "https://s3.test/" + key + "?put=1", nil
}

func TestHandler_RegisterAndPresignUploadSafety(t *testing.T) {
	wID := uuid.New()
	tID := uuid.New()
	st := &fakeStore{
		worker: &Worker{ID: wID, Status: "ONLINE"},
		task:   &Task{ID: tID, AssetID: uuid.New(), Type: TaskEncodeRung, RungName: "480p", PipelineVersion: 1},
	}
	h := NewHandler(st, fakePresigner{})
	r := gin.New()
	r.POST("/workers/register", func(c *gin.Context) { httpx.SetCallerID(c, uuid.New()); h.Register(c) })
	r.POST("/tasks/:id/presign-upload", func(c *gin.Context) { c.Set(workerContextKey, st.worker); h.PresignUpload(c) })

	// 1. Register worker
	regBody, _ := json.Marshal(map[string]any{"name": "azure-arm-1", "arch": "arm64", "cpu_cores": 2, "ram_mb": 2048})
	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/workers/register", bytes.NewReader(regBody))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("register: got %d (%s)", w.Code, w.Body.String())
	}

	// 2. Reject path traversal filename
	badFiles, _ := json.Marshal(map[string]any{"attempt": 1, "files": []string{"../evil.ts"}})
	w2 := httptest.NewRecorder()
	req2 := httptest.NewRequest("POST", "/tasks/"+tID.String()+"/presign-upload", bytes.NewReader(badFiles))
	req2.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w2, req2)
	if w2.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for path traversal, got %d", w2.Code)
	}

	// 3. Valid segment upload URLs
	goodFiles, _ := json.Marshal(map[string]any{"attempt": 1, "files": []string{"index.m3u8", "seg_00000.ts"}})
	w3 := httptest.NewRecorder()
	req3 := httptest.NewRequest("POST", "/tasks/"+tID.String()+"/presign-upload", bytes.NewReader(goodFiles))
	req3.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w3, req3)
	if w3.Code != http.StatusOK {
		t.Fatalf("presign-upload: got %d (%s)", w3.Code, w3.Body.String())
	}
}
