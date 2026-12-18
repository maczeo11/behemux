// cmd/transcoder claims transcode jobs and runs FFmpeg.
//
// It is a separate binary from the API for one reason: FFmpeg will happily
// consume every core on the host, and an API sharing a process with it stops
// answering health checks. Give this container a CPU limit.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/media"
	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/platform/config"
	"github.com/maczeo11/behemux/internal/platform/logger"
	"github.com/maczeo11/behemux/internal/platform/objectstore"
	"github.com/maczeo11/behemux/internal/platform/postgres"
)

var version = "dev"

func main() {
	cfg := config.MustLoad()
	log := logger.New(cfg.Env, "transcoder", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	pg := postgres.MustConnect(connectCtx, cfg.Postgres.DSN, cfg.Postgres.MaxConns)
	defer pg.Close()

	store, err := objectstore.New(objectstore.Config{
		Endpoint:       cfg.S3.Endpoint,
		PublicEndpoint: cfg.S3.PublicEndpoint,
		AccessKey:      cfg.S3.AccessKey,
		SecretKey:      cfg.S3.SecretKey,
		Region:         cfg.S3.Region,
	}, cfg.S3.BucketOriginals)
	if err != nil {
		log.Error("object store", "error", err)
		os.Exit(1)
	}

	jobRepo := media.NewJobRepo(pg)
	worker := transcode.NewWorker(
		transcode.Config{
			Concurrency: cfg.Transcode.Concurrency,
			WorkDir:     cfg.Transcode.TmpDir,
		},
		jobRepo,
		store,
		transcode.NewRunner(os.Getenv("FFMPEG_PATH")),
		transcode.NewProber(os.Getenv("FFPROBE_PATH")),
		log,
	)

	// The NATS JetStream consumer turns media.uploaded events into jobs, which
	// the worker then claims from Postgres. If NATS is down the worker still
	// drains jobs already in the queue.
	var wg sync.WaitGroup
	if nc, nerr := nats.Connect(cfg.NATS.URL); nerr == nil {
		defer nc.Close()
		if js, jerr := jetstream.New(nc); jerr == nil {
			if _, serr := js.CreateOrUpdateStream(connectCtx, jetstream.StreamConfig{
				Name:     cfg.NATS.Stream,
				Subjects: []string{"behemux.events.>"},
			}); serr == nil {
				if cons, cerr := js.CreateOrUpdateConsumer(connectCtx, cfg.NATS.Stream, jetstream.ConsumerConfig{
					Durable:       "behemux-transcoder",
					AckPolicy:     jetstream.AckExplicitPolicy,
					FilterSubject: "behemux.events.media.uploaded",
				}); cerr == nil {
					wg.Add(1)
					go func() {
						defer wg.Done()
						c := media.NewConsumer(cons, jobRepo, log)
						if err := c.Run(ctx); err != nil {
							log.Warn("consumer stopped", "error", err)
						}
					}()
				}
			}
		}
	}

	if err := worker.Run(ctx); err != nil {
		log.Error("worker stopped with error", "error", err)
		os.Exit(1)
	}
	wg.Wait()
	slog.SetDefault(log)
}
