package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/platform/errs"
	"github.com/maczeo11/behemux/internal/platform/httpx"
)

// A rendition upload includes the variant playlist and its segments.
const maxUploadFiles = 2000

const workerContextKey = "behemux_worker"

var segmentName = regexp.MustCompile(`^seg_[0-9]{5}\.ts$`)

// Store captures persistence required by the worker gateway HTTP handlers.
type Store interface {
	RegisterWorker(ctx context.Context, in RegisterWorkerInput) (*Worker, string, error)
	LookupWorkerByToken(ctx context.Context, token string) (*Worker, error)
	HeartbeatWorker(ctx context.Context, workerID uuid.UUID, freeRAMMB int, freeDiskMB int64, activeTasks int, status string) error
	ClaimTask(ctx context.Context, w *Worker, leaseTTL time.Duration) (*Task, error)
	HeartbeatTask(ctx context.Context, taskID, workerID uuid.UUID, attempt int, leaseTTL time.Duration, progress, speed float64) (bool, error)
	GetOwnedRunningTask(ctx context.Context, taskID, workerID uuid.UUID, attempt int) (*Task, error)
	CompleteTask(ctx context.Context, taskID, workerID uuid.UUID, attempt int, result []byte) (bool, error)
	FailTask(ctx context.Context, taskID, workerID uuid.UUID, attempt int, reason string, retryable bool) error
}

// Presigner issues short-lived object-store URLs for remote workers so workers
// never hold S3 root credentials.
type Presigner interface {
	Get(context.Context, string) (io.ReadCloser, error)
	Stat(context.Context, string) (int64, string, error)
	PresignedGetPublic(ctx context.Context, key string, ttl time.Duration) (string, error)
	PresignedPut(ctx context.Context, key string, ttl time.Duration) (string, error)
}

type Handler struct {
	HLSMaster     []byte
	Notifications *Notifications
	store         Store
	presigner     Presigner
	leaseTTL      time.Duration
}

func NewHandler(store Store, presigner Presigner) *Handler {
	return &Handler{store: store, presigner: presigner, leaseTTL: 60 * time.Second}
}

// WorkerAuthMiddleware authenticates worker agent requests using bm_wrk_ tokens.
func WorkerAuthMiddleware(store Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		token := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
		if !strings.HasPrefix(authHeader, "Bearer ") || token == "" {
			httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "worker bearer token required"))
			return
		}
		w, err := store.LookupWorkerByToken(c.Request.Context(), token)
		if err != nil {
			_ = c.Error(err)
			c.Abort()
			return
		}
		if w == nil {
			httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "invalid worker token"))
			return
		}
		c.Set(workerContextKey, w)
		c.Next()
	}
}

func currentWorker(c *gin.Context) (*Worker, bool) {
	v, ok := c.Get(workerContextKey)
	if !ok {
		return nil, false
	}
	w, ok := v.(*Worker)
	return w, ok && w != nil
}

// Register handles POST /api/v1/workers/register.
func (h *Handler) Register(c *gin.Context) {
	caller, ok := httpx.CallerID(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "authentication required"))
		return
	}
	if !httpx.HasScope(c, "worker") {
		httpx.Abort(c, errs.Forbidden("FORBIDDEN", "worker scope required"))
		return
	}

	var body struct {
		Name           string   `json:"name"`
		Arch           string   `json:"arch"`
		CPUCores       int      `json:"cpu_cores"`
		RAMMB          int      `json:"ram_mb"`
		FreeRAMMB      int      `json:"free_ram_mb"`
		FreeDiskMB     int64    `json:"free_disk_mb"`
		Encoders       []string `json:"encoders"`
		MaxConcurrency int      `json:"max_concurrency"`
		CostTier       CostTier `json:"cost_tier"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	if strings.TrimSpace(body.Name) == "" {
		httpx.Abort(c, errs.Invalid("INVALID_NAME", "worker name is required"))
		return
	}
	if body.Arch != "arm64" && body.Arch != "amd64" {
		httpx.Abort(c, errs.Invalid("INVALID_ARCH", "arch must be arm64 or amd64"))
		return
	}
	if body.CPUCores <= 0 || body.RAMMB <= 0 {
		httpx.Abort(c, errs.Invalid("INVALID_CAPACITY", "cpu_cores and ram_mb must be positive"))
		return
	}
	var orgPtr *uuid.UUID
	if orgID, ok := httpx.OrgID(c); ok {
		orgPtr = &orgID
	}

	w, token, err := h.store.RegisterWorker(c.Request.Context(), RegisterWorkerInput{
		OwnerID: &caller, OrgID: orgPtr,
		Name:           strings.TrimSpace(body.Name),
		Arch:           body.Arch,
		CPUCores:       body.CPUCores,
		RAMMB:          body.RAMMB,
		FreeRAMMB:      body.FreeRAMMB,
		FreeDiskMB:     body.FreeDiskMB,
		Encoders:       body.Encoders,
		MaxConcurrency: body.MaxConcurrency,
		CostTier:       body.CostTier,
	})
	if err != nil {
		_ = c.Error(err)
		return
	}
	httpx.Created(c, gin.H{
		"worker": w,
		"token":  token,
	})
}

// Heartbeat handles POST /api/v1/workers/:id/heartbeat.
func (h *Handler) Heartbeat(c *gin.Context) {
	w, ok := requireMatchingWorker(c)
	if !ok {
		return
	}
	var body struct {
		FreeRAMMB   int    `json:"free_ram_mb"`
		FreeDiskMB  int64  `json:"free_disk_mb"`
		ActiveTasks int    `json:"active_tasks"`
		Status      string `json:"status"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	if err := h.store.HeartbeatWorker(c.Request.Context(), w.ID, body.FreeRAMMB, body.FreeDiskMB, body.ActiveTasks, body.Status); err != nil {
		_ = c.Error(err)
		return
	}
	httpx.OK(c, gin.H{"status": "ok"})
}

// Claim handles POST /api/v1/workers/:id/claim.
func (h *Handler) Claim(c *gin.Context) {
	w, ok := requireMatchingWorker(c)
	if !ok {
		return
	}
	ctx := c.Request.Context()
	var wake <-chan struct{}
	if h.Notifications != nil && c.Query("wait") == "1" {
		ch, release := h.Notifications.subscribe(w)
		defer release()
		wake = ch
	}
	task, err := h.store.ClaimTask(ctx, w, h.leaseTTL)
	if err == nil && task == nil && wake != nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(20 * time.Second):
		case <-wake:
			task, err = h.store.ClaimTask(ctx, w, h.leaseTTL)
		}
	}
	if err != nil {
		_ = c.Error(err)
		return
	}
	if task == nil {
		httpx.OK(c, gin.H{"task": nil})
		return
	}
	if task.Type == TaskEncodeRung {
		task.RenditionSecret = transcode.RenditionSecret(h.HLSMaster, outputPrefix(task))
		c.Header("Cache-Control", "no-store")
	}
	var inputURL string
	if h.presigner != nil && task.StorageKey != "" {
		inputURL, err = h.presigner.PresignedGetPublic(c.Request.Context(), task.StorageKey, 2*time.Hour)
		if err != nil {
			_ = c.Error(err)
			return
		}
	}
	httpx.OK(c, gin.H{
		"task":      task,
		"input_url": inputURL,
		"lease_ttl": int(h.leaseTTL.Seconds()),
	})
}

// PresignUpload handles POST /api/v1/tasks/:id/presign-upload.
func (h *Handler) PresignUpload(c *gin.Context) {
	w, taskID, ok := taskRequest(c)
	if !ok {
		return
	}
	var body struct {
		Attempt int      `json:"attempt" binding:"required,min=1"`
		Files   []string `json:"files"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	if len(body.Files) == 0 || len(body.Files) > maxUploadFiles {
		httpx.Abort(c, errs.Invalid("INVALID_FILES", "files must contain 1..%d entries", maxUploadFiles))
		return
	}
	task, err := h.store.GetOwnedRunningTask(c.Request.Context(), taskID, w.ID, body.Attempt)
	if errors.Is(err, ErrTaskStolen) {
		httpx.Abort(c, errs.Conflict("TASK_STOLEN", "worker no longer holds active lease for task"))
		return
	}
	if err != nil {
		_ = c.Error(err)
		return
	}

	prefix := outputPrefix(task)
	urls := make(map[string]string, len(body.Files))
	for _, f := range body.Files {
		poster := task.Type == TaskPoster && f == "poster.webp"
		rendition := task.Type == TaskEncodeRung && (f == "index.m3u8" || segmentName.MatchString(f))
		if !poster && !rendition {
			httpx.Abort(c, errs.Invalid("INVALID_FILENAME", "unsafe filename %q", f))
			return
		}
		key := path.Join(prefix, f)
		if h.presigner != nil {
			u, perr := h.presigner.PresignedPut(c.Request.Context(), key, 15*time.Minute)
			if perr != nil {
				_ = c.Error(perr)
				return
			}
			urls[f] = u
		}
	}
	httpx.OK(c, gin.H{"urls": urls, "prefix": prefix})
}

// HeartbeatTask handles POST /api/v1/tasks/:id/heartbeat.
func (h *Handler) HeartbeatTask(c *gin.Context) {
	w, taskID, ok := taskRequest(c)
	if !ok {
		return
	}
	var body struct {
		Attempt  int     `json:"attempt" binding:"required,min=1"`
		Progress float64 `json:"progress"`
		Speed    float64 `json:"speed"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	alive, err := h.store.HeartbeatTask(c.Request.Context(), taskID, w.ID, body.Attempt, h.leaseTTL, body.Progress, body.Speed)
	if err != nil {
		_ = c.Error(err)
		return
	}
	if !alive {
		httpx.Abort(c, errs.Conflict("TASK_STOLEN", "worker no longer holds active lease for task"))
		return
	}
	httpx.OK(c, gin.H{"status": "ok"})
}

// CompleteTask handles POST /api/v1/tasks/:id/complete.
func (h *Handler) CompleteTask(c *gin.Context) {
	w, taskID, ok := taskRequest(c)
	if !ok {
		return
	}
	var body struct {
		Attempt int             `json:"attempt" binding:"required,min=1"`
		Result  json.RawMessage `json:"result"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	t, err := h.store.GetOwnedRunningTask(c.Request.Context(), taskID, w.ID, body.Attempt)
	if errors.Is(err, ErrTaskStolen) {
		httpx.Abort(c, errs.Conflict("TASK_STOLEN", "task lease expired"))
		return
	}
	if err != nil {
		_ = c.Error(err)
		return
	}
	if err = verifyOutput(c.Request.Context(), h.presigner, t, len(h.HLSMaster) > 0); err != nil {
		httpx.Abort(c, errs.Conflict("OUTPUT_INCOMPLETE", "task output missing or invalid"))
		return
	}
	readyToAssemble, err := h.store.CompleteTask(c.Request.Context(), taskID, w.ID, body.Attempt, body.Result)
	if errors.Is(err, ErrRejected) {
		httpx.OK(c, gin.H{"status": "rejected"})
		return
	}
	if errors.Is(err, ErrTaskStolen) {
		httpx.Abort(c, errs.Conflict("TASK_STOLEN", "worker no longer holds active lease for task"))
		return
	}
	if err != nil {
		_ = c.Error(err)
		return
	}
	httpx.OK(c, gin.H{"status": "succeeded", "ready_to_assemble": readyToAssemble})
}

// FailTask handles POST /api/v1/tasks/:id/fail.
func (h *Handler) FailTask(c *gin.Context) {
	w, taskID, ok := taskRequest(c)
	if !ok {
		return
	}
	var body struct {
		Attempt   int    `json:"attempt" binding:"required,min=1"`
		Reason    string `json:"reason"`
		Retryable bool   `json:"retryable"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	err := h.store.FailTask(c.Request.Context(), taskID, w.ID, body.Attempt, body.Reason, body.Retryable)
	if errors.Is(err, ErrTaskStolen) {
		httpx.Abort(c, errs.Conflict("TASK_STOLEN", "worker no longer holds active lease for task"))
		return
	}
	if err != nil {
		_ = c.Error(err)
		return
	}
	httpx.OK(c, gin.H{"status": "recorded"})
}

// taskRequest validates the route and identity. Store operations still fence
// each mutation by worker, lease and attempt.
func taskRequest(c *gin.Context) (*Worker, uuid.UUID, bool) {
	w, ok := currentWorker(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "worker authentication required"))
		return nil, uuid.Nil, false
	}
	taskID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ID", "task id is not a uuid"))
		return nil, uuid.Nil, false
	}
	return w, taskID, true
}

func requireMatchingWorker(c *gin.Context) (*Worker, bool) {
	w, ok := currentWorker(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "worker authentication required"))
		return nil, false
	}
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ID", "worker id is not a uuid"))
		return nil, false
	}
	if id != w.ID {
		httpx.Abort(c, errs.Forbidden("FORBIDDEN", "worker token does not match worker id"))
		return nil, false
	}
	return w, true
}
