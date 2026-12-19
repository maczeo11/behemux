package media

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

type delivery struct {
	jetstream.Msg
	body   string
	number uint64
	action string
}

func (d *delivery) Data() []byte    { return []byte(d.body) }
func (d *delivery) Subject() string { return "behemux.events.media.uploaded" }
func (d *delivery) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: d.number}, nil
}
func (d *delivery) Ack() error  { d.action += "ack"; return nil }
func (d *delivery) Term() error { d.action += "term"; return nil }
func (d *delivery) NakWithDelay(delay time.Duration) error {
	d.action += "retry " + delay.String()
	return nil
}

type failingSink struct {
	quarantineErr error
	recorded      bool
}

func (s *failingSink) Enqueue(context.Context, uuid.UUID, int) (uuid.UUID, error) {
	return uuid.Nil, errors.New("database error")
}
func (s *failingSink) Quarantine(context.Context, string, uint64, string, []byte, string) error {
	s.recorded = true
	return s.quarantineErr
}

func TestFailedUploadDisposition(t *testing.T) {
	const body = `{"event_type":"media.uploaded","payload":{"asset_id":"51dce94d-3583-4f4c-bf11-c77d65979459"}}`
	for _, tc := range []struct {
		name, body string
		attempt    uint64
		failure    error
		quarantine bool
		want       string
	}{
		{"first failure", body, 1, nil, false, "retry 1s"},
		{"capped backoff", body, 9, nil, false, "retry 1m0s"},
		{"exhausted", body, 10, nil, true, "term"},
		{"quarantine outage", body, 10, errors.New("offline"), true, "retry 1m0s"},
		{"invalid envelope", "{}", 1, nil, true, "term"},
		{"invalid during outage", "bad", 2, errors.New("offline"), true, "retry 2s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &delivery{body: tc.body, number: tc.attempt}
			s := &failingSink{quarantineErr: tc.failure}
			err := handleUpload(t.Context(), d, s, slog.Default())
			if err != nil || d.action != tc.want || s.recorded != tc.quarantine {
				t.Fatalf("delivery %d = %q, quarantine attempted %v, err %v, want %q, %v, nil", tc.attempt, d.action, s.recorded, err, tc.want, tc.quarantine)
			}
		})
	}
}
