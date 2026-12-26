package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/maczeo11/behemux/internal/scheduler"
)

func TestInvalidRungRemovesAttemptDirectory(t *testing.T) {
	a := agentClient{workDir: filepath.Join(t.TempDir(), "jobs")}
	task := &scheduler.Task{Type: scheduler.TaskEncodeRung, RungName: "invalid"}
	if _, err := a.processTask(t.Context(), task, "unused"); err == nil {
		t.Fatal("expected invalid rung to fail")
	}
	entries, err := os.ReadDir(a.workDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty work directory, got %v, %v", entries, err)
	}
}

func TestParseEncoders(t *testing.T) {
	raw := `Encoders:
 V..... libx264              libx264 H.264 / AVC
 V..... h264_vaapi           H.264/AVC (VAAPI)
`
	got := parseEncoders(raw)
	if !slices.Contains(got, "libx264") || !slices.Contains(got, "h264_vaapi") {
		t.Fatalf("unexpected encoders: %v", got)
	}
	if fallback := parseEncoders(""); !slices.Equal(fallback, []string{"libx264"}) {
		t.Fatalf("expected libx264 fallback, got %v", fallback)
	}
}

func TestFindRung(t *testing.T) {
	for _, name := range []string{"1080p", "720p", "480p", "360p", "240p"} {
		if _, ok := findRung(name); !ok {
			t.Errorf("missing rung %s", name)
		}
	}
	if _, ok := findRung("8k"); ok {
		t.Errorf("unexpected rung 8k")
	}
}
