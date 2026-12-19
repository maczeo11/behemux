package scheduler

import (
	"context"
	"errors"
	"io"
	"path"
	"strings"
	"sync"
)

// Verify the private objects before committing success. The transaction checks
// the attempt again after these network calls.
func verifyOutput(ctx context.Context, s Presigner, t *Task) error {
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
	var segments []string
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if strings.Contains(strings.ToUpper(line), "URI=") {
			return errors.New("external reference")
		}
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !segmentName.MatchString(line) {
			return errors.New("invalid segment")
		}
		segments = append(segments, line)
	}
	if len(segments) == 0 || len(segments) > 1999 {
		return errors.New("invalid segment count")
	}
	// Bound parallel HEAD requests per finishing rendition.
	var wg sync.WaitGroup
	failures := make([]error, len(segments))
	for i := range min(8, len(segments)) {
		wg.Go(func() {
			for j := i; j < len(segments); j += 8 {
				if err := check(segments[j]); err != nil {
					failures[j] = err
					return
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(failures...)
}
