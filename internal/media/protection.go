package media

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/platform/errs"
	"github.com/maczeo11/behemux/internal/platform/httpx"
)

const sessionLifetime = 15 * time.Minute
const sessionCookie = "bm_playback"

// EnableEncryption must be called before serving any requests.
func (h *PlaybackHandler) EnableEncryption(master []byte, secure bool) {
	h.master = master
	h.secure = secure
}

// A session supplements the normal credential. Every request still runs
// current authorization checks, including API key revocation.
func (h *PlaybackHandler) signature(c *gin.Context, a *PlaybackAsset, payload string) []byte {
	caller, _ := httpx.CallerID(c)
	org, scoped := httpx.OrgID(c)
	mac := hmac.New(sha256.New, h.master)
	_, _ = fmt.Fprintf(mac, "behemux/session/v1/%s/%t/%s/%s/%d/%s", caller, scoped, org, a.ID, a.PipelineVersion, payload)
	return mac.Sum(nil)
}

func (h *PlaybackHandler) issue(c *gin.Context, a *PlaybackAsset) {
	expires := time.Now().Add(sessionLifetime)
	payload := strconv.FormatInt(expires.Unix(), 10) + "." + uuid.NewString()
	value := payload + "." + hex.EncodeToString(h.signature(c, a, payload))
	cookie := &http.Cookie{
		Name:     sessionCookie,
		Value:    value,
		Path:     "/api/v1/videos/" + a.ID.String() + "/",
		Expires:  expires,
		MaxAge:   int(sessionLifetime.Seconds()),
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteStrictMode,
	}
	// Only plain HTTP development servers need cookies without Secure.
	if !h.secure && c.Request.TLS == nil {
		cookie.Secure = false
	}
	http.SetCookie(c.Writer, cookie)
}

func (h *PlaybackHandler) validSession(c *gin.Context, a *PlaybackAsset) bool {
	cookie, err := c.Request.Cookie(sessionCookie)
	if err != nil || len(h.master) != 32 {
		return false
	}
	parts := strings.Split(cookie.Value, ".")
	if len(parts) != 3 {
		return false
	}
	expiry, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || expiry <= time.Now().Unix() {
		return false
	}
	sig, err := hex.DecodeString(parts[2])
	return err == nil && hmac.Equal(sig, h.signature(c, a, parts[0]+"."+parts[1]))
}

// Session explicitly starts or renews the same cookie issued by Master.
func (h *PlaybackHandler) Session(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	a, ok := h.loadReadyAsset(c)
	if !ok {
		return
	}
	h.issue(c, a)
	c.JSON(http.StatusCreated, gin.H{
		"expires_in": int(sessionLifetime.Seconds()),
		"master_url": masterURL(a),
	})
}

type playbackVariant struct {
	object   string
	playlist []byte
	keyFile  string
}

// loadVariant applies the same session and manifest checks to playlist and key requests.
func (h *PlaybackHandler) loadVariant(c *gin.Context, a *PlaybackAsset) (*playbackVariant, bool) {
	if len(h.master) > 0 && !h.validSession(c, a) {
		httpx.Abort(c, errs.Unauthorized("PLAYBACK_SESSION_REQUIRED", "start or renew playback"))
		return nil, false
	}
	rung := c.Param("rung")
	if !rungNamePattern.MatchString(rung) {
		httpx.Abort(c, errs.Invalid("INVALID_RUNG", "unknown rendition"))
		return nil, false
	}
	for _, r := range a.Rungs {
		if r.Name != rung || r.Key == "" {
			continue
		}
		raw, err := readPlaylist(c.Request.Context(), h.store, r.Key)
		if err != nil {
			_ = c.Error(err)
			return nil, false
		}
		v := &playbackVariant{object: r.Key, playlist: raw}
		if len(h.master) > 0 {
			v.keyFile, err = transcode.PlaylistKey(raw)
			if err != nil {
				_ = c.Error(err)
				return nil, false
			}
		}
		return v, true
	}
	httpx.Abort(c, errs.NotFound("RENDITION_NOT_FOUND", "rendition not found"))
	return nil, false
}

// Key resolves the winning rendition from the database, never from a
// user-supplied object path or arbitrary key identifier.
func (h *PlaybackHandler) Key(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	c.Header("X-Content-Type-Options", "nosniff")
	a, ok := h.loadReadyAsset(c)
	if !ok {
		return
	}
	if len(h.master) != 32 {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	variant, ok := h.loadVariant(c, a)
	if !ok {
		return
	}
	if variant.keyFile != c.Param("key") {
		httpx.Abort(c, errs.NotFound("KEY_NOT_FOUND", "unknown rendition key"))
		return
	}
	secret := transcode.RenditionSecret(h.master, path.Dir(variant.object))
	c.Data(http.StatusOK, "application/octet-stream", transcode.ContentKey(secret, strings.TrimSuffix(variant.keyFile, ".bin")))
}
