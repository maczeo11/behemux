package transcode

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

type heartbeatStore struct {
	JobStore
	calls int
}

func (s *heartbeatStore) Heartbeat(_ context.Context, _ uuid.UUID, _ string, _ time.Duration, _, _ float64, _ []byte) (bool, error) {
	s.calls++
	if s.calls == 1 {
		return false, errors.New("temporary database error")
	}
	return false, nil
}

func TestHeartbeatDistinguishesLeaseLossFromCancellation(t *testing.T) {
	store := &heartbeatStore{}
	w := NewWorker(Config{HeartbeatEach: time.Millisecond}, store, nil, nil, nil, slog.Default())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if !w.heartbeat(ctx, &Job{}, &jobState{}) || store.calls != 2 {
		t.Fatalf("expected lease loss after a transient error, got %d calls", store.calls)
	}
	cancel()
	if w.heartbeat(ctx, &Job{}, &jobState{}) {
		t.Fatal("cancellation reported as lease loss")
	}
}

// recordingStore keeps the upload order and the final manifest, without
// retaining the encoded segments or requiring external storage credentials.
type recordingStore struct {
	JobStore
	lastKey string
	master  string
}

func (*recordingStore) PresignedGet(context.Context, string, time.Duration) (string, error) {
	return "../../../testdata/sample_360p.mp4", nil
}

func (s *recordingStore) Put(_ context.Context, key string, body io.Reader, size int64, contentType string) error {
	s.lastKey = key
	if !strings.HasSuffix(key, "/master.m3u8") {
		return nil
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	if int64(len(data)) != size || contentType != PlaylistMIME {
		return errors.New("incorrect playlist metadata")
	}
	s.master = string(data)
	return nil
}

func (s *recordingStore) Succeed(_ context.Context, _, _ uuid.UUID, _, masterKey, _ string, _, _ []byte, _ float64, _, _, _ int) error {
	if masterKey != s.lastKey {
		return errors.New("master must be uploaded last")
	}
	return nil
}

func TestDirectWorkerPublishesMasterLast(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s unavailable", tool)
		}
	}
	store := &recordingStore{}
	w := NewWorker(Config{WorkDir: t.TempDir(), Concurrency: 2}, store, store, NewRunner(""), NewProber(""), slog.Default())
	job := &Job{ID: uuid.New(), AssetID: uuid.New(), PipelineVersion: 1, ContentType: "video/mp4", Purpose: PurposeVOD}
	if err := w.runJob(t.Context(), job, &jobState{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(store.master, "360p/index.m3u8") || !strings.Contains(store.master, "240p/index.m3u8") {
		t.Fatalf("missing variant in %q", store.master)
	}
}
