package media

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/platform/events"
)

// RunUploads binds the shared durable consumer independently of the FFmpeg pool.
func RunUploads(ctx context.Context, js jetstream.JetStream, stream string, repo *JobRepo, log *slog.Logger) error {
	setup, cancel := context.WithTimeout(ctx, 10*time.Second)
	cons, err := js.CreateOrUpdateConsumer(setup, stream, jetstream.ConsumerConfig{
		Durable: "behemux-transcoder", FilterSubject: events.Prefix + ".media.uploaded",
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second, MaxDeliver: -1,
	})
	cancel()
	if err != nil {
		return err
	}
	iter, err := cons.Messages(jetstream.PullMaxMessages(1))
	if err != nil {
		return err
	}
	defer iter.Stop()
	stop := context.AfterFunc(ctx, iter.Stop)
	defer stop()
	log.Info("upload consumer ready", "stream", stream)
	for ctx.Err() == nil {
		msg, err := iter.Next()
		if err != nil {
			return err
		}
		if err := handleUpload(ctx, msg, repo, log); err != nil {
			return err
		}
	}
	return ctx.Err()
}

type uploadSink interface {
	Enqueue(context.Context, uuid.UUID, int) (uuid.UUID, error)
	Quarantine(context.Context, string, uint64, string, []byte, string) error
}

func parseUpload(data []byte) (uuid.UUID, error) {
	var e struct {
		EventType string `json:"event_type"`
		Payload   struct {
			AssetID uuid.UUID `json:"asset_id"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(data, &e); err != nil || e.EventType != "media.uploaded" || e.Payload.AssetID == uuid.Nil {
		return uuid.Nil, errors.New("invalid media.uploaded envelope")
	}
	return e.Payload.AssetID, nil
}

func handleUpload(ctx context.Context, msg jetstream.Msg, repo uploadSink, log *slog.Logger) error {
	meta, err := msg.Metadata()
	if err != nil {
		return err
	}
	asset, invalid := parseUpload(msg.Data())
	if invalid == nil {
		query, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err = repo.Enqueue(query, asset, 1)
		cancel()
		if err == nil {
			return msg.Ack()
		}
		log.Warn("enqueue failed", "asset_id", asset, "delivery", meta.NumDelivered, "error", err)
		if meta.NumDelivered < 10 {
			return msg.NakWithDelay(retryDelay(meta.NumDelivered))
		}
	}
	// Never terminate delivery until the original bytes are safely recorded.
	reason := "enqueue failed after repeated deliveries"
	if invalid != nil {
		reason = invalid.Error()
	}
	query, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := repo.Quarantine(query, meta.Stream, meta.Sequence.Stream, msg.Subject(), msg.Data(), reason); err != nil {
		log.Error("quarantine unavailable", "error", err)
		return msg.NakWithDelay(retryDelay(meta.NumDelivered))
	}
	log.Error("upload event quarantined", "stream", meta.Stream, "sequence", meta.Sequence.Stream, "reason", reason)
	return msg.Term()
}

func retryDelay(delivery uint64) time.Duration {
	return min(time.Minute, time.Second<<min(max(delivery, 1)-1, 6))
}

func (r *JobRepo) Quarantine(ctx context.Context, stream string, seq uint64, subject string, data []byte, reason string) error {
	_, err := r.pool.Exec(ctx, `INSERT INTO event_quarantine(stream,sequence,subject,payload,reason)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(stream,sequence) DO NOTHING`, stream, seq, subject, data, reason)
	return err
}
