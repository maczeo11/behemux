// cmd/dispatcher moves outbox rows to NATS JetStream.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/outbox"
	"github.com/maczeo11/behemux/internal/platform/config"
	"github.com/maczeo11/behemux/internal/platform/events"
	"github.com/maczeo11/behemux/internal/platform/logger"
	"github.com/maczeo11/behemux/internal/platform/postgres"
)

var version = "dev"

func main() {
	cfg := config.MustLoadInfrastructure()
	log := logger.New(cfg.Env, "dispatcher", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	pg := postgres.MustConnect(connectCtx, cfg.Postgres.DSN, cfg.Postgres.MaxConns)
	defer pg.Close()

	events.Run(ctx, cfg.NATS.URL, log, func(ctx context.Context, js jetstream.JetStream) error {
		if err := events.Provision(ctx, js, cfg.NATS); err != nil {
			return err
		}
		d := outbox.New(&outbox.PGStore{Pool: pg}, &outbox.JetStreamPublisher{JS: js}, events.Prefix, 100, cfg.OutboxPollInterval, log)
		return d.Run(ctx)
	})
}
