// Package outbox polls unpublished rows and publishes them to NATS JetStream.
package outbox

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
)

type Row struct {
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
	MarkPublished(ctx context.Context, id int64) error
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
	t := time.NewTicker(d.ticker)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			d.log.Info("dispatcher stopping")
			return nil
		case <-t.C:
			if err := d.tick(ctx); err != nil {
				d.log.Error("tick failed", "error", err)
			}
		}
	}
}

// tick publishes one batch.
func (d *Dispatcher) tick(ctx context.Context) error {
	rows, err := d.store.Claim(ctx, d.batch)
	if err != nil {
		return err
	}
	for _, r := range rows {
		subject := d.subjectPrefix + "." + r.EventType
		value, _ := json.Marshal(map[string]any{
			"event_id":     r.EventID,
			"event_type":   r.EventType,
			"aggregate_id": r.AggregateID,
			"payload":      json.RawMessage(r.Payload),
			"published_at": time.Now().UTC(),
		})
		if err := d.pub.Publish(ctx, subject, r.EventID, value); err != nil {
			d.log.Error("publish failed", "event_id", r.EventID, "subject", subject, "error", err)
			continue
		}
		if err := d.store.MarkPublished(ctx, r.ID); err != nil {
			d.log.Error("mark published failed", "event_id", r.EventID, "error", err)
		}
	}
	return nil
}

// SKIP LOCKED so two dispatchers never grab the same row.
const claimSQL = `
WITH claimed AS (
    SELECT id FROM outbox
     WHERE published_at IS NULL
     ORDER BY id
       FOR UPDATE SKIP LOCKED
     LIMIT $1
)
SELECT c.id, o.event_id, o.event_type, o.aggregate_id, o.payload
  FROM claimed c
  JOIN outbox o ON o.id = c.id`

// PGStore is the Postgres implementation.
type PGStore struct{ Pool *pgxpool.Pool }

func (s *PGStore) Claim(ctx context.Context, n int) ([]Row, error) {
	rows, err := s.Pool.Query(ctx, claimSQL, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Row
	for rows.Next() {
		var r Row
		if err := rows.Scan(&r.ID, &r.EventID, &r.EventType, &r.AggregateID, &r.Payload); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// MarkPublished marks a row as published.
func (s *PGStore) MarkPublished(ctx context.Context, id int64) error {
	_, err := s.Pool.Exec(ctx, `
		UPDATE outbox SET published_at = now()
		 WHERE id = $1 AND published_at IS NULL`, id)
	return err
}
