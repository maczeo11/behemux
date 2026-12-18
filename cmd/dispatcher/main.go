// cmd/dispatcher moves outbox rows to Kafka.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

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

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Kafka.Brokers...),
		kgo.DefaultProduceTopic(cfg.Kafka.Topic),
	)
	if err != nil {
		log.Error("kafka client", "error", err)
		os.Exit(1)
	}
	defer client.Close()

	d := outbox.New(&outbox.PGStore{Pool: pg}, client, cfg.Kafka.Topic, 100, 2*time.Second, log)
	if err := d.Run(ctx); err != nil {
		log.Error("dispatcher stopped with error", "error", err)
		os.Exit(1)
	}
}
