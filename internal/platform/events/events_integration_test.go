//go:build integration

package events_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/platform/config"
	"github.com/maczeo11/behemux/internal/platform/events"
	"github.com/maczeo11/behemux/internal/testbroker"
)

const subject = events.Prefix + ".media.uploaded"

func provision(t *testing.T, js jetstream.JetStream, replicas int) jetstream.Stream {
	t.Helper()
	cfg := config.NATS{Stream: "TEST", MaxBytes: 1 << 20, MaxAge: time.Hour, Replicas: replicas}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var err error
	for ctx.Err() == nil {
		if err = events.Provision(ctx, js, cfg); err == nil {
			stream, e := js.Stream(ctx, cfg.Stream)
			if e == nil {
				return stream
			}
			err = e
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("provision stream: %v", err)
	return nil
}

func TestFileStoreRestart(t *testing.T) {
	b := testbroker.Start(t)
	js := b.Connect(t)
	s := provision(t, js, 1)
	ctx := t.Context()
	c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "reader", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"processed", "pending"} {
		if _, err := js.Publish(ctx, subject, []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	m, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	b.Stop()
	b.Launch(t)
	js = b.Connect(t)
	c, err = js.Consumer(ctx, "TEST", "reader")
	if err != nil {
		t.Fatal(err)
	}
	m, err = c.Next(jetstream.FetchMaxWait(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	// An abrupt process kill can precede the durable ACK checkpoint.
	// At-least-once permits a replay, but the unread message must survive.
	if string(m.Data()) == "processed" {
		if err := m.DoubleAck(ctx); err != nil {
			t.Fatal(err)
		}
		m, err = c.Next(jetstream.FetchMaxWait(5 * time.Second))
		if err != nil {
			t.Fatal(err)
		}
	}
	if string(m.Data()) != "pending" {
		t.Fatalf("unread delivery after restart = %q, want pending", m.Data())
	}
}

func TestStreamLeaderFailover(t *testing.T) {
	nodes := testbroker.Cluster(t)
	js := nodes["alpha"].Connect(t)
	s := provision(t, js, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	if _, err := js.Publish(ctx, subject, []byte("before")); err != nil {
		t.Fatal(err)
	}
	info, err := s.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Cluster == nil || len(info.Cluster.Replicas) != 2 {
		t.Fatalf("expected three replicas, got %+v", info.Cluster)
	}
	if err := events.Provision(ctx, js, config.NATS{Stream: "TEST", Replicas: 1, MaxAge: time.Hour, MaxBytes: 1 << 20}); err == nil {
		t.Fatal("stream would silently lose replication")
	}
	leader := info.Cluster.Leader
	if nodes[leader] == nil {
		t.Fatalf("unexpected stream leader %q", leader)
	}
	nodes[leader].Stop()
	for name, node := range nodes {
		if name != leader {
			js = node.Connect(t)
			break
		}
	}
	for ctx.Err() == nil {
		attempt, stop := context.WithTimeout(ctx, time.Second)
		_, err = js.Publish(attempt, subject, []byte("after"), jetstream.WithMsgID("after"))
		stop()
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("publish after loss of %s: %v", leader, err)
	}
	s, err = js.Stream(ctx, "TEST")
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.GetMsg(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if string(first.Data) != "before" {
		t.Fatalf("recovered message = %q, want before", first.Data)
	}
}
