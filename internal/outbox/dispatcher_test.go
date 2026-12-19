package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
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

func (f *fakeStore) MarkPublished(_ context.Context, id int64, _ string) error {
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
	slices.SortFunc(pub.msgs, func(a, b publishedMsg) int { return strings.Compare(a.eventID, b.eventID) })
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

type unavailablePublisher struct{}

func (unavailablePublisher) Publish(context.Context, string, string, []byte) error {
	return errors.New("no publish confirmation")
}

func TestDispatcherRequiresConfirmation(t *testing.T) {
	store := &fakeStore{rows: []Row{{ID: 1, Payload: json.RawMessage("{}")}}, done: map[int64]bool{}}
	d := New(store, unavailablePublisher{}, "events", 1, time.Hour, slog.Default())
	if err := d.tick(t.Context()); err == nil || len(store.marks) > 0 {
		t.Fatalf("failed publish: error=%v marked=%v, want error and no marks", err, store.marks)
	}
}

func TestDispatcherDrainsBacklog(t *testing.T) {
	store := &fakeStore{done: map[int64]bool{}}
	for i := range 25 {
		store.rows = append(store.rows, Row{ID: int64(i), Payload: json.RawMessage("{}")})
	}
	d := New(store, &fakePublisher{}, "events", 10, time.Hour, slog.Default())
	if err := d.tick(t.Context()); err != nil || len(store.marks) != 25 {
		t.Fatalf("one drain: marked=%d err=%v, want 25 and nil", len(store.marks), err)
	}
}
