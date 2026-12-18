package httpx

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/maczeo11/behemux/internal/platform/errs"
)

const (
	CallerIDKey = "caller_id"
	OrgIDKey    = "org_id"
	ScopesKey   = "auth_scopes"
	ClaimsKey   = "jwt_claims"
)

// SetCallerID sets the authenticated caller's UUID in the gin context.
func SetCallerID(c *gin.Context, id uuid.UUID) {
	c.Set(CallerIDKey, id)
}

// SetOrgID sets the authenticated organization's UUID in the gin context.
func SetOrgID(c *gin.Context, id uuid.UUID) {
	c.Set(OrgIDKey, id)
}

// OrgID retrieves the authenticated organization's UUID from the gin context.
func OrgID(c *gin.Context) (uuid.UUID, bool) {
	if v, exists := c.Get(OrgIDKey); exists {
		if id, ok := v.(uuid.UUID); ok && id != uuid.Nil {
			return id, true
		}
	}
	return uuid.Nil, false
}

// SetScopes stores granted API key scopes on the gin context.
func SetScopes(c *gin.Context, scopes []string) {
	c.Set(ScopesKey, scopes)
}

// HasScope checks whether the caller holds the requested scope. JWT callers
// without explicit API-key scope restrictions are treated as full-scope users.
func HasScope(c *gin.Context, want string) bool {
	v, exists := c.Get(ScopesKey)
	if !exists {
		return true
	}
	scopes, ok := v.([]string)
	if !ok {
		return false
	}
	for _, s := range scopes {
		if s == want || s == "admin" {
			return true
		}
	}
	return false
}

// CallerID retrieves the authenticated caller's UUID from the gin context.
func CallerID(c *gin.Context) (uuid.UUID, bool) {
	if v, exists := c.Get(CallerIDKey); exists {
		if id, ok := v.(uuid.UUID); ok && id != uuid.Nil {
			return id, true
		}
	}
	if v, exists := c.Get("user_id"); exists {
		if id, ok := v.(uuid.UUID); ok && id != uuid.Nil {
			return id, true
		}
	}
	return uuid.Nil, false
}

// ErrorResponse is the JSON shape for errors.
type ErrorResponse struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Details any    `json:"details,omitempty"`
	} `json:"error"`
}

// Abort writes a JSON error and aborts.
func Abort(c *gin.Context, err error) {
	code := errs.HTTPStatus(err)
	resp := ErrorResponse{}
	resp.Error.Code = errs.Code(err)

	var e *errs.Error
	if errors.As(err, &e) {
		resp.Error.Message = e.Message
		resp.Error.Details = e.Details
	} else {
		resp.Error.Message = "internal error"
	}
	c.JSON(code, resp)
	c.Abort()
}

// BindJSON decodes and returns false on bad JSON.
func BindJSON(c *gin.Context, dst any) bool {
	if err := c.ShouldBindJSON(dst); err != nil {
		Abort(c, errs.Invalid("INVALID_BODY", "request body is not valid JSON"))
		return false
	}
	return true
}

func OK(c *gin.Context, body any)      { c.JSON(http.StatusOK, body) }
func Created(c *gin.Context, body any) { c.JSON(http.StatusCreated, body) }

// Middleware catches errors left by handlers and writes a JSON response.
func Middleware(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Next()
		if len(c.Errors) == 0 {
			return
		}
		err := c.Errors.Last().Err
		log.Error("request failed", "path", c.Request.URL.Path, "error", err)
		Abort(c, err)
	}
}
