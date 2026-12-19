package scheduler

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/platform/events"
)

// Each gateway receives its own transient hints. PostgreSQL owns durable work.
type Notifications struct {
	mu       sync.Mutex
	waiting  map[scope]map[chan struct{}]struct{}
	assembly chan struct{}
}
type scope struct{ org, owner uuid.UUID }

func NewNotifications() *Notifications {
	return &Notifications{waiting: make(map[scope]map[chan struct{}]struct{}), assembly: make(chan struct{}, 1)}
}

func tenant(org, owner *uuid.UUID) scope {
	if org != nil {
		return scope{org: *org}
	}
	if owner != nil {
		return scope{owner: *owner}
	}
	return scope{}
}

// Subscribe before querying PostgreSQL to avoid a missed wake-up between SELECT and sleep.
func (n *Notifications) subscribe(w *Worker) (<-chan struct{}, func()) {
	key := tenant(w.OrgID, w.OwnerID)
	ch := make(chan struct{}, 1)
	n.mu.Lock()
	if n.waiting[key] == nil {
		n.waiting[key] = make(map[chan struct{}]struct{})
	}
	n.waiting[key][ch] = struct{}{}
	n.mu.Unlock()
	return ch, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		delete(n.waiting[key], ch)
		if len(n.waiting[key]) == 0 {
			delete(n.waiting, key)
		}
	}
}

func (n *Notifications) signal(data []byte) {
	var e struct {
		Payload struct {
			Org   *uuid.UUID `json:"org_id"`
			Owner *uuid.UUID `json:"owner_id"`
			Type  TaskType   `json:"type"`
		} `json:"payload"`
	}
	if json.Unmarshal(data, &e) != nil {
		return
	}
	if e.Payload.Type == TaskAssemble {
		select {
		case n.assembly <- struct{}{}:
		default:
		}
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for ch := range n.waiting[tenant(e.Payload.Org, e.Payload.Owner)] {
		select {
		case ch <- struct{}{}:
			return
		default:
		}
	}
}

func (n *Notifications) Listen(ctx context.Context, js jetstream.JetStream, stream string, log *slog.Logger) error {
	setup, cancel := context.WithTimeout(ctx, 5*time.Second)
	cons, err := js.CreateConsumer(setup, stream, jetstream.ConsumerConfig{
		FilterSubject: events.Prefix + ".task.available", DeliverPolicy: jetstream.DeliverNewPolicy,
		AckPolicy: jetstream.AckNonePolicy, InactiveThreshold: time.Minute, MemoryStorage: true,
	})
	cancel()
	if err != nil {
		return err
	}
	iter, err := cons.Messages()
	if err != nil {
		return err
	}
	defer iter.Stop()
	stop := context.AfterFunc(ctx, iter.Stop)
	defer stop()
	log.Info("task notifications connected")
	for ctx.Err() == nil {
		m, err := iter.Next()
		if err != nil {
			return err
		}
		n.signal(m.Data())
	}
	return ctx.Err()
}
