package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/maczeo11/behemux/internal/platform/httpx"
)

func init() { gin.SetMode(gin.TestMode) }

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

type segmentStore struct {
	fakePresigner
	playlist string
	checks   atomic.Int32
}

func (s *segmentStore) Get(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(s.playlist)), nil
}

func (s *segmentStore) Stat(context.Context, string) (int64, string, error) {
	s.checks.Add(1)
	return 192, "video/mp2t", nil
}

func TestVerifyEncryptedOutput(t *testing.T) {
	task := &Task{Type: TaskEncodeRung, RungName: "360p"}
	for _, tc := range []struct {
		tag   string
		valid bool
	}{
		{"", false},
		{`#EXT-X-KEY:METHOD=AES-128,URI="https://example.org/key"`, false},
		{`#EXT-X-KEY:METHOD=AES-128,URI="keys/0123456789abcdef0123456789abcdef.bin"`, true},
	} {
		s := &segmentStore{playlist: "#EXTM3U\n" + tc.tag + "\nseg_00000.ts\n#EXT-X-ENDLIST\n"}
		if err := verifyOutput(t.Context(), s, task, true); (err == nil) != tc.valid {
			t.Errorf("directive %q: %v", tc.tag, err)
		}
	}
}

func TestVerifyOutputSegmentBudget(t *testing.T) {
	task := &Task{Type: TaskEncodeRung, RungName: "360p"}
	for _, count := range []int{0, 1, 9, 1999, 2000} {
		store := &segmentStore{playlist: "#EXTM3U\n" + strings.Repeat("seg_00000.ts\n", count) + "#EXT-X-ENDLIST\n"}
		err := verifyOutput(t.Context(), store, task, false)
		if count == 0 || count == 2000 {
			if err == nil || store.checks.Load() != 0 {
				t.Errorf("%d segments should fail before checking storage", count)
			}
		} else if err != nil || int(store.checks.Load()) != count {
			t.Errorf("%d segments: got %d checks, error %v", count, store.checks.Load(), err)
		}
	}
}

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

func TestTaskRouteValidation(t *testing.T) {
	h := NewHandler(&fakeStore{}, fakePresigner{})
	for name, handler := range map[string]gin.HandlerFunc{
		"presign": h.PresignUpload, "heartbeat": h.HeartbeatTask,
		"complete": h.CompleteTask, "fail": h.FailTask,
	} {
		t.Run(name, func(t *testing.T) {
			for _, authenticated := range []bool{false, true} {
				w := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(w)
				c.Params = gin.Params{{Key: "id", Value: "invalid"}}
				want := http.StatusUnauthorized
				if authenticated {
					c.Set(workerContextKey, &Worker{ID: uuid.New()})
					want = http.StatusBadRequest
				}
				handler(c)
				if w.Code != want || !c.IsAborted() {
					t.Errorf("authenticated=%v: got %d, want abort %d", authenticated, w.Code, want)
				}
			}
		})
	}
}
