package main

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

type hostCaps struct {
	Arch       string
	CPUCores   int
	RAMMB      int
	FreeRAMMB  int
	FreeDiskMB int64
	Encoders   []string
}

func detectHostCaps(ctx context.Context, ffmpegPath string) hostCaps {
	if ffmpegPath == "" {
		ffmpegPath = "ffmpeg"
	}
	arch := runtime.GOARCH
	if arch != "arm64" && arch != "amd64" {
		arch = "amd64"
	}
	cores := max(1, runtime.NumCPU())
	caps := hostCaps{
		Arch:       arch,
		CPUCores:   cores,
		RAMMB:      2048,
		FreeRAMMB:  1536,
		FreeDiskMB: 10240,
		Encoders:   detectEncoders(ctx, ffmpegPath),
	}
	caps.refreshMemory()
	return caps
}

// Linux exposes available memory including reclaimable pages. Respect
// container limits when the unified cgroup hierarchy is mounted.
func (c *hostCaps) refreshMemory() {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		kb, err := strconv.Atoi(f[1])
		if err != nil {
			continue
		}
		switch f[0] {
		case "MemTotal:":
			c.RAMMB = kb / 1024
		case "MemAvailable:":
			c.FreeRAMMB = kb / 1024
		}
	}
	limit, _ := os.ReadFile("/sys/fs/cgroup/memory.max")
	used, _ := os.ReadFile("/sys/fs/cgroup/memory.current")
	maxBytes, e1 := strconv.Atoi(strings.TrimSpace(string(limit)))
	current, e2 := strconv.Atoi(strings.TrimSpace(string(used)))
	if e1 == nil && e2 == nil && maxBytes > 0 {
		c.RAMMB = min(c.RAMMB, maxBytes>>20)
		c.FreeRAMMB = min(c.FreeRAMMB, max(0, maxBytes-current)>>20)
	}
}

func detectEncoders(ctx context.Context, ffmpegPath string) []string {
	cmd := exec.CommandContext(ctx, ffmpegPath, "-hide_banner", "-encoders") //nolint:gosec // ffmpegPath comes from trusted operator env/flag
	out, err := cmd.Output()
	if err != nil {
		return []string{"libx264"}
	}
	return parseEncoders(string(out))
}

func parseEncoders(raw string) []string {
	candidates := []string{"libx264", "libx265", "h264_nvenc", "h264_vaapi", "h264_videotoolbox"}
	var found []string
	for _, c := range candidates {
		if strings.Contains(raw, c) {
			found = append(found, c)
		}
	}
	if len(found) == 0 {
		return []string{"libx264"}
	}
	return found
}
