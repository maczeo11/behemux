// Package outbox polls unpublished rows and publishes them to NATS JetStream.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
)

type Row struct {
	ClaimToken  string
	ID          int64
	EventID     string
	EventType   string
	AggregateID string
	Payload     json.RawMessage
}

type Publisher interface {
	Publish(ctx context.Context, subject, eventID string, payload []byte) error
}

// JetStreamPublisher publishes outbox events with NATS MsgID deduplication.
type JetStreamPublisher struct {
	JS jetstream.JetStream
}

func (p *JetStreamPublisher) Publish(ctx context.Context, subject, eventID string, payload []byte) error {
	_, err := p.JS.Publish(ctx, subject, payload, jetstream.WithMsgID(eventID))
	return err
}

type Store interface {
	Claim(ctx context.Context, n int) ([]Row, error)
	MarkPublished(ctx context.Context, id int64, token string) error
}

type Dispatcher struct {
	store         Store
	pub           Publisher
	subjectPrefix string
	batch         int
	ticker        time.Duration
	log           *slog.Logger
}

func New(store Store, pub Publisher, subjectPrefix string, batch int, ticker time.Duration, log *slog.Logger) *Dispatcher {
	return &Dispatcher{
		store:         store,
		pub:           pub,
		subjectPrefix: subjectPrefix,
		batch:         batch,
		ticker:        ticker,
		log:           log,
	}
}

// Run polls until ctx is done.
func (d *Dispatcher) Run(ctx context.Context) error {
	d.log.Info("dispatcher started", "subject_prefix", d.subjectPrefix, "batch", d.batch)
	for ctx.Err() == nil {
		if err := d.tick(ctx); err != nil && ctx.Err() == nil {
			d.log.Error("outbox drain failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(d.ticker):
		}
	}
	return nil
}

// Drain full batches without waiting for the idle polling interval.
func (d *Dispatcher) tick(ctx context.Context) error {
	for ctx.Err() == nil {
		n, err := d.batchOnce(ctx)
		if err != nil || n < d.batch {
			return err
		}
	}
	return ctx.Err()
}

func (d *Dispatcher) batchOnce(parent context.Context) (int, error) {
	// Bound the entire batch below the 60s reservation, including broker waits.
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	rows, err := d.store.Claim(ctx, d.batch)
	if err != nil {
		return 0, err
	}
	// Independent publishers share the batch deadline. Delivery order is not guaranteed.
	failures := make([]error, len(rows))
	queue := make(chan int, len(rows))
	for i := range rows {
		queue <- i
	}
	close(queue)
	var wg sync.WaitGroup
	for range min(8, len(rows)) {
		wg.Go(func() {
			for i := range queue {
				if ctx.Err() != nil {
					return
				}
				if err := d.publish(ctx, rows[i]); err != nil {
					failures[i] = fmt.Errorf("event %s: %w", rows[i].EventID, err)
				}
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return len(rows), errors.Join(failures...)
}

func (d *Dispatcher) publish(ctx context.Context, r Row) error {
	value, err := json.Marshal(map[string]any{
		"event_id": r.EventID, "event_type": r.EventType, "aggregate_id": r.AggregateID,
		"payload": r.Payload, "published_at": time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	if err := d.pub.Publish(ctx, d.subjectPrefix+"."+r.EventType, r.EventID, value); err != nil {
		return err
	}
	return d.store.MarkPublished(ctx, r.ID, r.ClaimToken)
}

// The UPDATE persists ownership after the row locks are released.
const claimSQL = `
WITH candidates AS (
 SELECT id FROM outbox
 WHERE published_at IS NULL AND (claim_until IS NULL OR claim_until <= now())
 ORDER BY id FOR UPDATE SKIP LOCKED LIMIT $1
), claimed AS (
 UPDATE outbox o SET claim_token=$2,claim_until=now()+interval '60 seconds',attempts=attempts+1
 FROM candidates c WHERE o.id=c.id
 RETURNING o.id,o.event_id,o.event_type,o.aggregate_id,o.payload
)
SELECT * FROM claimed ORDER BY id`

type PGStore struct{ Pool *pgxpool.Pool }

func (s *PGStore) Claim(ctx context.Context, n int) ([]Row, error) {
	token := uuid.NewString()
	rows, err := s.Pool.Query(ctx, claimSQL, n, token)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		r := Row{ClaimToken: token}
		if err := rows.Scan(&r.ID, &r.EventID, &r.EventType, &r.AggregateID, &r.Payload); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *PGStore) MarkPublished(ctx context.Context, id int64, token string) error {
	tag, err := s.Pool.Exec(ctx, `
 UPDATE outbox SET published_at=now(),claim_token=NULL,claim_until=NULL
 WHERE id=$1 AND claim_token=$2 AND claim_until>now() AND published_at IS NULL`, id, token)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("outbox claim lost")
	}
	return nil
}
