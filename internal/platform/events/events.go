// Package events supervises the connection shared by each JetStream role.
package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/platform/config"
)

const Prefix = "behemux.events"

// Provision is owned by the dispatcher. Subscribers only bind to the stream.
func Provision(ctx context.Context, js jetstream.JetStream, cfg config.NATS) error {
	setup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	existing, err := js.Stream(setup, cfg.Stream)
	if err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		return err
	}
	if err == nil {
		info := existing.CachedInfo()
		if info.Config.Replicas > cfg.Replicas {
			return fmt.Errorf("refusing to reduce stream replicas from %d to %d", info.Config.Replicas, cfg.Replicas)
		}
		if info.State.Bytes > uint64(max(cfg.MaxBytes, 0)) || (info.State.Msgs > 0 && time.Since(info.State.FirstTime) > cfg.MaxAge && (info.Config.MaxAge == 0 || info.Config.MaxAge > cfg.MaxAge)) {
			return errors.New("stream limits would evict retained data, raise NATS_MAX_BYTES or NATS_MAX_AGE before retrying")
		}
	}
	_, err = js.CreateOrUpdateStream(setup, jetstream.StreamConfig{
		Name: cfg.Stream, Subjects: []string{Prefix + ".>"}, Storage: jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew,
		MaxBytes: cfg.MaxBytes, MaxAge: cfg.MaxAge, Replicas: cfg.Replicas, Duplicates: 2 * time.Minute,
	})
	return err
}

// Run recreates the entire session on disconnect, including failed initial setup.
func Run(ctx context.Context, url string, log *slog.Logger, serve func(context.Context, jetstream.JetStream) error) {
	delay := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := session(ctx, url, serve)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			delay = time.Second
		}
		log.Warn("jetstream unavailable", "error", err, "retry_in", delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(30*time.Second, delay*2)
	}
}

func session(parent context.Context, url string, serve func(context.Context, jetstream.JetStream) error) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	nc, err := nats.Connect(url, nats.NoReconnect(), nats.Timeout(3*time.Second),
		nats.ClosedHandler(func(*nats.Conn) { cancel() }))
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	return serve(ctx, js)
}
