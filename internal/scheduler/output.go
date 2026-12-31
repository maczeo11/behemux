package scheduler

import (
	"context"
	"errors"
	"io"
	"path"
	"strings"
	"sync"

	"github.com/maczeo11/behemux/internal/media/transcode"
)

// Verify the private objects before committing success. The transaction checks
// the attempt again after these network calls.
func verifyOutput(ctx context.Context, s Presigner, t *Task, encrypted bool) error {
	if t.Type == TaskProbe {
		return nil
	}
	prefix := outputPrefix(t)
	check := func(name string) error {
		size, _, err := s.Stat(ctx, path.Join(prefix, name))
		if err != nil {
			return err
		}
		if size < 1 {
			return errors.New("empty object")
		}
		if encrypted && t.Type == TaskEncodeRung && size%16 != 0 {
			return errors.New("misaligned AES-128 segment")
		}
		return nil
	}
	if t.Type == TaskPoster {
		return check("poster.webp")
	}
	rc, err := s.Get(ctx, path.Join(prefix, "index.m3u8"))
	if err != nil {
		return err
	}
	data, readErr := io.ReadAll(io.LimitReader(rc, (1<<20)+1))
	if err := errors.Join(readErr, rc.Close()); err != nil {
		return err
	}
	raw := strings.TrimSpace(string(data))
	if len(data) > 1<<20 || !strings.HasPrefix(raw, "#EXTM3U") || !strings.HasSuffix(raw, "#EXT-X-ENDLIST") {
		return errors.New("incomplete playlist")
	}
	if encrypted {
		if _, err := transcode.PlaylistKey(data); err != nil {
			return err
		}
	}
	var segments []string
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimSpace(line)
		if encrypted && transcode.ValidKeyLine(line) {
			continue
		}
		if strings.Contains(strings.ToUpper(line), "URI=") {
			return errors.New("external reference")
		}
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if len(segments) >= maxUploadFiles-1 {
			return errors.New("invalid segment count")
		}
		if !segmentName.MatchString(line) {
			return errors.New("invalid segment")
		}
		segments = append(segments, line)
	}
	if len(segments) == 0 {
		return errors.New("invalid segment count")
	}
	// Bound parallel HEAD requests per finishing rendition.
	var wg sync.WaitGroup
	parallelism := min(8, len(segments))
	failures := make([]error, parallelism)
	for i := range parallelism {
		wg.Go(func() {
			for j := i; j < len(segments); j += parallelism {
				if err := check(segments[j]); err != nil {
					failures[i] = err
					return
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(failures...)
}
