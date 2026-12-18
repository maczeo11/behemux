package media

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

// Consumer turns NATS JetStream media.uploaded events into transcode jobs.
type Consumer struct {
	cons    jetstream.Consumer
	jobRepo *JobRepo
	log     *slog.Logger
}

// NewConsumer builds a JetStream event consumer.
func NewConsumer(cons jetstream.Consumer, jobRepo *JobRepo, log *slog.Logger) *Consumer {
	return &Consumer{cons: cons, jobRepo: jobRepo, log: log}
}

type event struct {
	EventID   string          `json:"event_id"`
	EventType string          `json:"event_type"`
	Payload   json.RawMessage `json:"payload"`
}

// Run consumes until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	c.log.Info("jetstream consumer started")
	iter, err := c.cons.Messages()
	if err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		iter.Stop()
	}()

	for {
		msg, err := iter.Next()
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgIteratorClosed) || ctx.Err() != nil {
				return nil
			}
			c.log.Error("jetstream next failed", "error", err)
			continue
		}
		var evt event
		if err := json.Unmarshal(msg.Data(), &evt); err != nil {
			c.log.Warn("bad event payload", "error", err)
			_ = msg.Term()
			continue
		}
		if evt.EventType == "media.uploaded" {
			c.handleUploaded(ctx, evt)
		}
		if err := msg.Ack(); err != nil {
			c.log.Warn("ack failed", "error", err)
		}
	}
}

func (c *Consumer) handleUploaded(ctx context.Context, evt event) {
	var p struct {
		AssetID string `json:"asset_id"`
	}
	if err := json.Unmarshal(evt.Payload, &p); err != nil || p.AssetID == "" {
		c.log.Warn("media.uploaded missing asset_id", "event_id", evt.EventID)
		return
	}
	assetID, err := uuid.Parse(p.AssetID)
	if err != nil {
		c.log.Warn("media.uploaded bad asset_id", "event_id", evt.EventID, "asset_id", p.AssetID)
		return
	}
	qCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := c.jobRepo.Enqueue(qCtx, assetID, 1); err != nil {
		c.log.Error("enqueue failed", "asset_id", assetID, "error", err)
		return
	}
	c.log.Info("enqueued transcode job", "asset_id", assetID)
}
