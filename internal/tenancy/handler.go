package tenancy

import (
	"context"
	"regexp"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/maczeo11/behemux/internal/platform/errs"
	"github.com/maczeo11/behemux/internal/platform/httpx"
)

var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,48}[a-z0-9]$`)

// Repository captures persistence operations needed by tenancy HTTP handlers.
type Repository interface {
	CreateOrg(ctx context.Context, ownerID uuid.UUID, name, slug string, maxConcurrent int) (*Org, error)
	GetMembershipRole(ctx context.Context, orgID, userID uuid.UUID) (Role, bool, error)
	CreateAPIKey(ctx context.Context, orgID, createdBy uuid.UUID, name string, scopes []string) (*APIKey, string, error)
	ListAPIKeys(ctx context.Context, orgID uuid.UUID) ([]APIKey, error)
	RevokeAPIKey(ctx context.Context, orgID, keyID uuid.UUID) (bool, error)
}

type Handler struct{ repo Repository }

func NewHandler(repo Repository) *Handler { return &Handler{repo: repo} }

// CreateOrg handles POST /api/v1/orgs.
func (h *Handler) CreateOrg(c *gin.Context) {
	if _, key := c.Get(httpx.ScopesKey); key {
		httpx.Abort(c, errs.Forbidden("FORBIDDEN", "user identity required to create an organization"))
		return
	}
	callerID, ok := httpx.CallerID(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "authentication required"))
		return
	}
	var body struct {
		Name               string `json:"name"`
		Slug               string `json:"slug"`
		MaxConcurrentTasks int    `json:"max_concurrent_tasks"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	name := strings.TrimSpace(body.Name)
	slug := strings.ToLower(strings.TrimSpace(body.Slug))
	if len(name) < 2 || len(name) > 80 {
		httpx.Abort(c, errs.Invalid("INVALID_NAME", "name must be 2..80 characters"))
		return
	}
	if !slugPattern.MatchString(slug) {
		httpx.Abort(c, errs.Invalid("INVALID_SLUG", "slug must be 3..50 lowercase alphanumeric/hyphen characters"))
		return
	}
	org, err := h.repo.CreateOrg(c.Request.Context(), callerID, name, slug, body.MaxConcurrentTasks)
	if err != nil {
		_ = c.Error(err)
		return
	}
	httpx.Created(c, org)
}

// CreateAPIKey handles POST /api/v1/orgs/:orgID/keys.
func (h *Handler) CreateAPIKey(c *gin.Context) {
	orgID, callerID, ok := h.requireAdmin(c)
	if !ok {
		return
	}
	var body struct {
		Name   string   `json:"name"`
		Scopes []string `json:"scopes"`
	}
	if !httpx.BindJSON(c, &body) {
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" || len(name) > 80 {
		httpx.Abort(c, errs.Invalid("INVALID_NAME", "key name must be 1..80 characters"))
		return
	}
	scopes := body.Scopes
	if len(scopes) == 0 {
		scopes = []string{"ingest", "playback"}
	}
	for _, sc := range scopes {
		if !IsValidScope(sc) {
			httpx.Abort(c, errs.Invalid("INVALID_SCOPE", "unsupported scope %q", sc))
			return
		}
	}
	key, plaintext, err := h.repo.CreateAPIKey(c.Request.Context(), orgID, callerID, name, scopes)
	if err != nil {
		_ = c.Error(err)
		return
	}
	httpx.Created(c, gin.H{
		"key":    key,
		"secret": plaintext,
	})
}

// ListAPIKeys handles GET /api/v1/orgs/:orgID/keys.
func (h *Handler) ListAPIKeys(c *gin.Context) {
	orgID, _, ok := h.requireAdmin(c)
	if !ok {
		return
	}
	keys, err := h.repo.ListAPIKeys(c.Request.Context(), orgID)
	if err != nil {
		_ = c.Error(err)
		return
	}
	httpx.OK(c, gin.H{"keys": keys})
}

// RevokeAPIKey handles DELETE /api/v1/orgs/:orgID/keys/:keyID.
func (h *Handler) RevokeAPIKey(c *gin.Context) {
	orgID, _, ok := h.requireAdmin(c)
	if !ok {
		return
	}
	keyID, err := uuid.Parse(c.Param("keyID"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ID", "key id is not a uuid"))
		return
	}
	revoked, err := h.repo.RevokeAPIKey(c.Request.Context(), orgID, keyID)
	if err != nil {
		_ = c.Error(err)
		return
	}
	if !revoked {
		httpx.Abort(c, errs.NotFound("KEY_NOT_FOUND", "api key not found"))
		return
	}
	httpx.OK(c, gin.H{"revoked": true})
}

func (h *Handler) requireAdmin(c *gin.Context) (uuid.UUID, uuid.UUID, bool) {
	callerID, ok := httpx.CallerID(c)
	if !ok {
		httpx.Abort(c, errs.Unauthorized("UNAUTHORIZED", "authentication required"))
		return uuid.Nil, uuid.Nil, false
	}
	orgID, err := uuid.Parse(c.Param("orgID"))
	if err != nil {
		httpx.Abort(c, errs.Invalid("INVALID_ORG_ID", "org id is not a uuid"))
		return uuid.Nil, uuid.Nil, false
	}
	if _, key := c.Get(httpx.ScopesKey); key {
		bound, ok := httpx.OrgID(c)
		if !ok || bound != orgID || !httpx.HasScope(c, "admin") {
			httpx.Abort(c, errs.Forbidden("FORBIDDEN", "admin key for this organization required"))
			return uuid.Nil, uuid.Nil, false
		}
	}
	role, member, err := h.repo.GetMembershipRole(c.Request.Context(), orgID, callerID)
	if err != nil {
		_ = c.Error(err)
		return uuid.Nil, uuid.Nil, false
	}
	if !member || (role != RoleOwner && role != RoleAdmin) {
		httpx.Abort(c, errs.Forbidden("FORBIDDEN", "org admin role required"))
		return uuid.Nil, uuid.Nil, false
	}
	return orgID, callerID, true
}
