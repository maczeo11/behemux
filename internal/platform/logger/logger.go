// Package logger configures slog.
//
// Redaction is handled here rather than at call sites, because a call site that
// has to remember to redact is a call site that will eventually forget.
package logger

import (
	"log/slog"
	"os"
	"strings"
)

// sensitive keys are replaced wholesale. Matching is substring and
// case-insensitive so "webhook_secret" and "Authorization" both hit.
var sensitive = []string{
	"password", "secret", "token", "authorization", "cookie",
	"signature", "card", "cvv", "api_key", "apikey",
}

func redact(groups []string, a slog.Attr) slog.Attr {
	_ = groups
	k := strings.ToLower(a.Key)
	for _, s := range sensitive {
		if strings.Contains(k, s) {
			return slog.String(a.Key, "[REDACTED]")
		}
	}
	return a
}

// New builds the process logger. Development gets human-readable text; anything
// else gets JSON, because that is what a log aggregator can query.
func New(env, service, version string) *slog.Logger {
	level := slog.LevelInfo
	if env == "development" {
		level = slog.LevelDebug
	}
	opts := &slog.HandlerOptions{Level: level, ReplaceAttr: redact}

	var h slog.Handler
	if env == "development" {
		h = slog.NewTextHandler(os.Stdout, opts)
	} else {
		h = slog.NewJSONHandler(os.Stdout, opts)
	}
	return slog.New(h).With(
		slog.String("service", service),
		slog.String("version", version),
	)
}
