// cmd/dispatcher moves outbox rows to NATS JetStream.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/outbox"
	"github.com/maczeo11/behemux/internal/platform/config"
	"github.com/maczeo11/behemux/internal/platform/logger"
	"github.com/maczeo11/behemux/internal/platform/postgres"
)

var version = "dev"

func main() {
	cfg := config.MustLoad()
	log := logger.New(cfg.Env, "dispatcher", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	pg := postgres.MustConnect(connectCtx, cfg.Postgres.DSN, cfg.Postgres.MaxConns)
	defer pg.Close()

	nc, err := nats.Connect(cfg.NATS.URL)
	if err != nil {
		log.Error("nats connect", "error", err)
		os.Exit(1)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Error("jetstream init", "error", err)
		os.Exit(1)
	}
	if _, err := js.CreateOrUpdateStream(connectCtx, jetstream.StreamConfig{
		Name:     cfg.NATS.Stream,
		Subjects: []string{"behemux.events.>"},
	}); err != nil {
		log.Error("jetstream stream", "error", err)
		os.Exit(1)
	}

	d := outbox.New(&outbox.PGStore{Pool: pg}, &outbox.JetStreamPublisher{JS: js}, "behemux.events", 100, 2*time.Second, log)
	if err := d.Run(ctx); err != nil {
		log.Error("dispatcher stopped with error", "error", err)
		os.Exit(1)
	}
}
