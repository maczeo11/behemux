//go:build integration

package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/maczeo11/behemux/internal/media"
	"github.com/maczeo11/behemux/internal/platform/config"
	"github.com/maczeo11/behemux/internal/platform/events"
	"github.com/maczeo11/behemux/internal/testbroker"
)

// Each connection uses a private schema so Claim cannot take unrelated rows.
func testStore(t *testing.T) *PGStore {
	t.Helper()
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://behemux:behemux@localhost:5433/behemux?sslmode=disable"
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "test_" + uuid.New().String()[:8]
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	for _, table := range []string{"outbox", "event_quarantine", "transcode_jobs"} {
		if _, err := pool.Exec(t.Context(), "CREATE TABLE "+table+" (LIKE public."+table+" INCLUDING ALL)"); err != nil {
			t.Fatal(err)
		}
	}
	return &PGStore{Pool: pool}
}

func seed(t *testing.T, s *PGStore) uuid.UUID {
	t.Helper()
	asset := uuid.New()
	_, err := s.Pool.Exec(t.Context(), `INSERT INTO outbox(event_id,event_type,aggregate_type,aggregate_id,payload)
 VALUES(gen_random_uuid(),'media.uploaded','media_asset',$1,jsonb_build_object('asset_id',$1::uuid))`, asset)
	if err != nil {
		t.Fatal(err)
	}
	return asset
}

func TestDispatcher_ReservationSurvivesRestart(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	seed(t, s)
	claim := func(n int) []Row {
		t.Helper()
		rows, err := s.Claim(ctx, 10)
		if err != nil || len(rows) != n {
			t.Fatalf("Claim = %d rows, %v, want %d", len(rows), err, n)
		}
		return rows
	}
	first := claim(1)[0]
	claim(0)
	if _, err := s.Pool.Exec(ctx, "UPDATE outbox SET claim_until=now()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	next := claim(1)[0]
	if err := s.MarkPublished(ctx, first.ID, first.ClaimToken); err == nil {
		t.Fatal("stale owner marked the new claim")
	}
	if err := s.MarkPublished(ctx, next.ID, next.ClaimToken); err != nil {
		t.Fatal(err)
	}
	claim(0)
}

func TestUploadDelivery(t *testing.T) {
	s := testStore(t)
	asset := seed(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	broker := testbroker.Start(t)
	js := broker.Connect(t)
	cfg := config.NATS{Stream: "UPLOADS", Replicas: 1, MaxAge: time.Hour, MaxBytes: 1 << 20}
	// Exercise the actual startup supervisor before the stream exists.
	done := make(chan struct{})
	failed := make(chan struct{}, 1)
	go func() {
		defer close(done)
		events.Run(ctx, broker.URL, slog.Default(), func(ctx context.Context, client jetstream.JetStream) error {
			err := media.RunUploads(ctx, client, cfg.Stream, media.NewJobRepo(s.Pool), slog.Default())
			select {
			case failed <- struct{}{}:
			default:
			}
			return err
		})
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := events.Provision(ctx, js, cfg); err != nil {
		t.Fatal(err)
	}
	// Use a real database error, then restore writes after observing a failed insert.
	exec := func(q string) {
		t.Helper()
		if _, err := s.Pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE SEQUENCE attempts; ALTER TABLE transcode_jobs ADD COLUMN attempt_no bigint DEFAULT nextval('attempts'), ADD CONSTRAINT block_writes CHECK(false)`)
	pub := &JetStreamPublisher{JS: js}
	d := New(s, pub, events.Prefix, 1, time.Second, slog.Default())
	if err := d.tick(ctx); err != nil {
		t.Fatal(err)
	}
	wait := func(sql string) {
		t.Helper()
		for {
			var ok bool
			if err := s.Pool.QueryRow(ctx, sql).Scan(&ok); err != nil {
				t.Fatal(err)
			}
			if ok {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("timed out waiting for %s", sql)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	wait("SELECT is_called FROM attempts")
	exec("ALTER TABLE transcode_jobs DROP CONSTRAINT block_writes")
	wait("SELECT count(*)=1 FROM transcode_jobs")
	// Simulate losing the publish marker and replaying the same event ID.
	exec("UPDATE outbox SET published_at=NULL")
	if err := d.tick(ctx); err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(ctx, cfg.Stream)
	if err != nil {
		t.Fatal(err)
	}
	if n := stream.CachedInfo().State.Msgs; n != 1 {
		t.Fatalf("replayed stream size = %d, want 1", n)
	}
	subject := events.Prefix + ".media.uploaded"
	data := []byte(fmt.Sprintf(`{"event_type":"media.uploaded","payload":{"asset_id":"%s"}}`, asset))
	if err := pub.Publish(ctx, subject, uuid.NewString(), data); err != nil {
		t.Fatal(err)
	}
	wait("SELECT last_value>=3 FROM attempts")
	if err := pub.Publish(ctx, subject, uuid.NewString(), []byte("broken")); err != nil {
		t.Fatal(err)
	}
	wait("SELECT count(*)=1 FROM event_quarantine WHERE payload='broken'::bytea")
	var n int
	if err := s.Pool.QueryRow(ctx, "SELECT count(*) FROM transcode_jobs").Scan(&n); err != nil || n != 1 {
		t.Fatalf("job count = %d, %v, want 1", n, err)
	}
}

func TestConcurrentDispatchers(t *testing.T) {
	s := testStore(t)
	for range 20 {
		seed(t, s)
	}
	type result struct {
		rows []Row
		err  error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	ctx := t.Context()
	for range 2 {
		go func() {
			<-start
			rows, err := s.Claim(ctx, 10)
			results <- result{rows, err}
		}()
	}
	close(start)
	seen := map[int64]bool{}
	for range 2 {
		r := <-results
		if r.err != nil || len(r.rows) != 10 {
			t.Errorf("concurrent claim = %d rows, %v, want 10, nil", len(r.rows), r.err)
		}
		for _, row := range r.rows {
			if seen[row.ID] {
				t.Errorf("row %d claimed twice", row.ID)
			}
			seen[row.ID] = true
		}
	}
}

func TestFullStreamPreservesOutbox(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	js := testbroker.Start(t).Connect(t)
	ctx := t.Context()
	cfg := config.NATS{Stream: "TINY", Replicas: 1, MaxAge: time.Hour, MaxBytes: 128}
	if err := events.Provision(ctx, js, cfg); err != nil {
		t.Fatal(err)
	}
	d := New(s, &JetStreamPublisher{JS: js}, events.Prefix, 10, time.Second, slog.Default())
	if err := d.tick(ctx); err == nil {
		t.Fatal("expected rejection when the envelope exceeds stream capacity")
	}
	var pending bool
	if err := s.Pool.QueryRow(ctx, "SELECT published_at IS NULL FROM outbox").Scan(&pending); err != nil || !pending {
		t.Fatalf("pending after rejection = %v, %v, want true, nil", pending, err)
	}
	cfg.MaxBytes = 1 << 20
	if err := events.Provision(ctx, js, cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(ctx, "UPDATE outbox SET claim_until=now()"); err != nil {
		t.Fatal(err)
	}
	if err := d.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Pool.QueryRow(ctx, "SELECT published_at IS NULL FROM outbox").Scan(&pending); err != nil || pending {
		t.Fatalf("pending after retry = %v, %v, want false, nil", pending, err)
	}
}
