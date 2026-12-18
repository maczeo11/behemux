package main

import (
	"context"
	"os/exec"
	"runtime"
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
	return hostCaps{
		Arch:       arch,
		CPUCores:   cores,
		RAMMB:      2048,
		FreeRAMMB:  1536,
		FreeDiskMB: 10240,
		Encoders:   detectEncoders(ctx, ffmpegPath),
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
