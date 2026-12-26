package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestIdleExitInterruptsLongPoll(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer srv.Close()
	a := agentClient{baseURL: srv.URL, http: srv.Client(), log: slog.Default(), idleExit: 100 * time.Millisecond}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	start := time.Now()
	a.pollLoop(ctx, ctx, "test")
	if d := time.Since(start); d < 90*time.Millisecond || d > time.Second {
		t.Fatalf("idle exit after %v", d)
	}
}
