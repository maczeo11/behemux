// Package scheduler implements capability-aware, tenant-fair task placement
// and lease-fenced worker orchestration.
package scheduler

import (
	"slices"
	"time"

	"github.com/google/uuid"
)

type TaskType string

const (
	TaskProbe      TaskType = "PROBE"
	TaskEncodeRung TaskType = "ENCODE_RUNG"
	TaskPoster     TaskType = "POSTER"
	TaskAssemble   TaskType = "ASSEMBLE"
)

type CostTier string

const (
	CostLocal      CostTier = "local"
	CostSpot       CostTier = "spot"
	CostServerless CostTier = "serverless"
)

type Worker struct {
	OwnerID         *uuid.UUID `json:"-"`
	ID              uuid.UUID  `json:"id"`
	OrgID           *uuid.UUID `json:"org_id,omitempty"`
	Name            string     `json:"name"`
	Arch            string     `json:"arch"`
	CPUCores        int        `json:"cpu_cores"`
	RAMMB           int        `json:"ram_mb"`
	FreeRAMMB       int        `json:"free_ram_mb"`
	FreeDiskMB      int64      `json:"free_disk_mb"`
	Encoders        []string   `json:"encoders"`
	MaxConcurrency  int        `json:"max_concurrency"`
	ActiveTasks     int        `json:"active_tasks"`
	CostTier        CostTier   `json:"cost_tier"`
	Status          string     `json:"status"`
	LastHeartbeatAt time.Time  `json:"last_heartbeat_at"`
}

type Task struct {
	DurationSecs    float64    `json:"duration_secs"`
	ID              uuid.UUID  `json:"id"`
	JobID           uuid.UUID  `json:"job_id"`
	AssetID         uuid.UUID  `json:"asset_id"`
	OrgID           *uuid.UUID `json:"org_id,omitempty"`
	Type            TaskType   `json:"task_type"`
	RungName        string     `json:"rung_name,omitempty"`
	RequiredRAMMB   int        `json:"required_ram_mb"`
	PreferredArch   string     `json:"preferred_arch,omitempty"`
	EstimatedCost   float64    `json:"estimated_cost"`
	Status          string     `json:"status"`
	WorkerID        *uuid.UUID `json:"worker_id,omitempty"`
	Attempt         int        `json:"attempt"`
	Progress        float64    `json:"progress"`
	Speed           float64    `json:"speed,omitempty"`
	StorageKey      string     `json:"storage_key,omitempty"`
	ContentType     string     `json:"content_type,omitempty"`
	Purpose         string     `json:"purpose,omitempty"`
	PipelineVersion int        `json:"pipeline_version"`
}

const minWorkerScratchDiskMB int64 = 512

// RungRequirements returns baseline resource hints for an ABR rung.
func RungRequirements(rungName string) (ramMB int, preferredArch string, estimatedCost float64) {
	switch rungName {
	case "1080p":
		return 1024, "amd64", 1.0
	case "720p":
		return 512, "amd64", 0.5
	default:
		return 256, "arm64", 0.2
	}
}

// Eligible reports whether worker w can safely execute task t.
func Eligible(w Worker, t Task) bool {
	if w.Status != "ONLINE" {
		return false
	}
	if w.ActiveTasks >= w.MaxConcurrency {
		return false
	}
	if w.FreeRAMMB < t.RequiredRAMMB {
		return false
	}
	if w.FreeDiskMB < minWorkerScratchDiskMB {
		return false
	}
	if (w.OrgID == nil) != (t.OrgID == nil) || w.OrgID != nil && *w.OrgID != *t.OrgID {
		return false
	}
	if t.Type == TaskEncodeRung && len(w.Encoders) > 0 && !slices.Contains(w.Encoders, "libx264") {
		return false
	}
	return true
}

// Score ranks a worker for a task (higher is better). Returns (0, false) if ineligible.
func Score(w Worker, t Task, orgActiveTasks, orgMaxTasks int) (float64, bool) {
	if !Eligible(w, t) {
		return 0, false
	}
	if orgMaxTasks > 0 && orgActiveTasks >= orgMaxTasks {
		return 0, false
	}

	score := 100.0

	// Prefer cheaper compute tiers first.
	switch w.CostTier {
	case CostLocal:
		score += 30
	case CostSpot:
		score += 15
	case CostServerless:
		score += 0
	}

	// Reward matching the task's preferred CPU architecture.
	if t.PreferredArch != "" && w.Arch == t.PreferredArch {
		score += 15
	}

	// Prefer less-loaded workers to spread encodes across nodes.
	loadRatio := float64(w.ActiveTasks) / float64(max(1, w.MaxConcurrency))
	score -= loadRatio * 25

	// Fair-queue penalty for tenants already consuming a high share of their quota.
	if orgMaxTasks > 0 {
		score -= (float64(orgActiveTasks) / float64(orgMaxTasks)) * 20
	}

	return score, true
}
