package scheduler

import (
	"context"
	"errors"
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

const workerContextKey = "behemux_worker"

var safeFilenamePattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

// Store captures persistence required by the worker gateway HTTP handlers.
type Store interface {
	RegisterWorker(ctx context.Context, in RegisterWorkerInput) (*Worker, string, error)
	LookupWorkerByToken(ctx context.Context, token string) (*Worker, error)
	HeartbeatWorker(ctx context.Context, workerID uuid.UUID, freeRAMMB int, freeDiskMB int64, activeTasks int, status string) error
	ClaimTask(ctx context.Context, w *Worker, leaseTTL time.Duration) (*Task, error)
	HeartbeatTask(ctx context.Context, taskID, workerID uuid.UUID, leaseTTL time.Duration, progress, speed float64) (bool, error)
	GetOwnedRunningTask(ctx context.Context, taskID, workerID uuid.UUID) (*Task, error)
	CompleteTask(ctx context.Context, taskID, workerID uuid.UUID, result []byte) (bool, error)
	FailTask(ctx context.Context, taskID, workerID uuid.UUID, reason string, retryable bool) error
}

// Presigner issues short-lived object-store URLs for remote workers so workers
// never hold S3 root credentials.
type Presigner interface {
	PresignedGetPublic(ctx context.Context, key string, ttl time.Duration) (string, error)
	PresignedPut(ctx context.Context, key string, ttl time.Duration) (string, error)
}

type Handler struct {
	store     Store
	presigner Presigner
	leaseTTL  time.Duration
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
	if _, ok := httpx.CallerID(c); !ok {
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
		OrgID:          orgPtr,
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
	w, ok := h.requireMatchingWorker(c)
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
	w, ok := h.requireMatchingWorker(c)
	if !ok {
		return
	}
	task, err := h.store.ClaimTask(c.Request.Context(), w, h.leaseTTL)
	if err != nil {
		_ = c.Error(err)
		return
	}
	if task == nil {
		httpx.OK(c, gin.H{"task": nil})
		return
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
	w, ok := currentWorker(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "worker authentication required"))
		return
	}
	taskID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ID", "task id is not a uuid"))
		return
	}
	var body struct {
		Files []string `json:"files"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	if len(body.Files) == 0 || len(body.Files) > 2000 {
		httpx.Abort(c, errs.Invalid("INVALID_FILES", "files must contain 1..2000 entries"))
		return
	}
	task, err := h.store.GetOwnedRunningTask(c.Request.Context(), taskID, w.ID)
	if errors.Is(err, ErrTaskStolen) {
		httpx.Abort(c, errs.Conflict("TASK_STOLEN", "worker no longer holds active lease for task"))
		return
	}
	if err != nil {
		_ = c.Error(err)
		return
	}

	prefix := transcode.RenditionPrefix(task.AssetID.String(), task.PipelineVersion, task.RungName)
	if task.Type == TaskPoster {
		prefix = path.Join("renditions", task.AssetID.String(), "v"+itoa(task.PipelineVersion))
	}

	urls := make(map[string]string, len(body.Files))
	for _, f := range body.Files {
		if !safeFilenamePattern.MatchString(f) || strings.Contains(f, "..") {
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
	w, ok := currentWorker(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "worker authentication required"))
		return
	}
	taskID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ID", "task id is not a uuid"))
		return
	}
	var body struct {
		Progress float64 `json:"progress"`
		Speed    float64 `json:"speed"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	alive, err := h.store.HeartbeatTask(c.Request.Context(), taskID, w.ID, h.leaseTTL, body.Progress, body.Speed)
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
	w, ok := currentWorker(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "worker authentication required"))
		return
	}
	taskID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ID", "task id is not a uuid"))
		return
	}
	var body struct {
		Result []byte `json:"result"`
	}
	_ = c.ShouldBindJSON(&body)
	readyToAssemble, err := h.store.CompleteTask(c.Request.Context(), taskID, w.ID, body.Result)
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
	w, ok := currentWorker(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "worker authentication required"))
		return
	}
	taskID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ID", "task id is not a uuid"))
		return
	}
	var body struct {
		Reason    string `json:"reason"`
		Retryable bool   `json:"retryable"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	err = h.store.FailTask(c.Request.Context(), taskID, w.ID, body.Reason, body.Retryable)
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

func (h *Handler) requireMatchingWorker(c *gin.Context) (*Worker, bool) {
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

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
