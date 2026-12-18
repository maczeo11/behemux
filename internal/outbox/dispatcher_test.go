package outbox

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type fakeStore struct {
	mu    sync.Mutex
	rows  []Row
	done  map[int64]bool
	marks []int64
}

func (f *fakeStore) Claim(_ context.Context, n int) ([]Row, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Row
	for _, r := range f.rows {
		if len(out) >= n {
			break
		}
		if !f.done[r.ID] {
			out = append(out, r)
		}
	}
	return out, nil
}

func (f *fakeStore) MarkPublished(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.done[id] = true
	f.marks = append(f.marks, id)
	return nil
}

type publishedMsg struct {
	subject string
	eventID string
	payload []byte
}

type fakePublisher struct {
	mu   sync.Mutex
	msgs []publishedMsg
}

func (f *fakePublisher) Publish(_ context.Context, subject, eventID string, payload []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, publishedMsg{subject: subject, eventID: eventID, payload: payload})
	return nil
}

func TestDispatcher_PublishThenMark(t *testing.T) {
	store := &fakeStore{
		rows: []Row{
			{ID: 1, EventID: "evt_1", EventType: "media.uploaded", AggregateID: "ma_1", Payload: json.RawMessage(`{"asset_id":"ma_1"}`)},
			{ID: 2, EventID: "evt_2", EventType: "media.transcode.completed", AggregateID: "ma_2", Payload: json.RawMessage(`{"asset_id":"ma_2"}`)},
		},
		done: map[int64]bool{},
	}
	pub := &fakePublisher{}

	d := New(store, pub, "behemux.events", 10, time.Second, slog.Default())
	if err := d.tick(context.Background()); err != nil {
		t.Fatalf("tick: %v", err)
	}

	if len(pub.msgs) != 2 {
		t.Fatalf("published %d messages, want 2", len(pub.msgs))
	}
	if pub.msgs[0].subject != "behemux.events.media.uploaded" || pub.msgs[1].subject != "behemux.events.media.transcode.completed" {
		t.Errorf("unexpected subjects: %+v", pub.msgs)
	}
	if len(store.marks) != 2 {
		t.Fatalf("marked %d rows, want 2", len(store.marks))
	}
}

// second tick shouldn't republish already-done rows
func TestDispatcher_DoesNotRepublish(t *testing.T) {
	store := &fakeStore{
		rows: []Row{{ID: 1, EventID: "evt_1", EventType: "media.uploaded", AggregateID: "ma_1", Payload: json.RawMessage(`{}`)}},
		done: map[int64]bool{},
	}
	pub := &fakePublisher{}

	d := New(store, pub, "behemux.events", 10, time.Second, slog.Default())
	_ = d.tick(context.Background())
	_ = d.tick(context.Background())

	if len(pub.msgs) != 1 {
		t.Errorf("published %d messages over two ticks, want 1", len(pub.msgs))
	}
}
