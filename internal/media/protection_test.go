package media

import (
	"bytes"
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/platform/httpx"
)

type testSegments struct {
	*fakePlaybackStore
	origin string
}

func (s *testSegments) PresignPublicGet(_ context.Context, key string, _ time.Duration) (string, error) {
	return s.origin + "/" + key + "?sig=test", nil
}

func TestSessionCookieTransport(t *testing.T) {
	for _, tc := range []struct {
		scheme             string
		production, secure bool
	}{
		{"http", true, true}, {"https", false, true}, {"http", false, false},
	} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, tc.scheme+"://localhost/", nil)
		h := NewPlaybackHandler(nil)
		h.EnableEncryption(bytes.Repeat([]byte{1}, 32), tc.production)
		h.issue(c, readyAsset())
		res := w.Result()
		cookies := res.Cookies()
		res.Body.Close()
		if len(cookies) != 1 || cookies[0].Secure != tc.secure || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteStrictMode {
			t.Errorf("incorrect playback cookie flags for %+v", tc)
		}
	}
}

// Exercise the actual FFmpeg muxer, authenticated HTTP handlers and HLS
// demuxer. Only the object store and upstream identity are fixtures.
func TestEncryptedPlayback(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("requires FFmpeg")
	}
	a := readyAsset()
	master := bytes.Repeat([]byte{42}, 32)
	prefix := transcode.RenditionPrefix(a.ID.String(), 1, "360p/attempt-2")
	a.Rungs = []PlaybackRung{{Name: "360p", Key: prefix + "/index.m3u8"}}
	dir := t.TempDir()
	runner := transcode.NewRunner("")
	runner.RenditionSecret = transcode.RenditionSecret(master, prefix)
	sample := filepath.Join("..", "..", "testdata", "sample_360p.mp4")
	src := filepath.Join(t.TempDir(), "source.mp4")
	// Exercise segment boundaries and IV changes, not only the first frame.
	if out, err := exec.CommandContext(t.Context(), "ffmpeg", "-nostdin", "-v", "error", "-stream_loop", "2", "-i", sample, "-c", "copy", src).CombinedOutput(); err != nil {
		t.Fatalf("fixture: %v %s", err, out)
	}
	if err := runner.RunRendition(t.Context(), src, transcode.LadderFor(360)[0], dir, 18000000, nil); err != nil {
		t.Fatal(err)
	}
	read := func(name string) []byte {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	raw := read("index.m3u8")
	if bytes.Count(raw, []byte("#EXTINF:")) < 3 {
		t.Fatal("expected at least three segments")
	}
	id, err := transcode.PlaylistKey(raw)
	if err != nil {
		t.Fatal(err)
	}
	store := &fakePlaybackStore{assets: map[uuid.UUID]*PlaybackAsset{a.ID: a}, objects: map[string]string{
		a.MasterKey: "#EXTM3U\n360p/attempt-2/index.m3u8\n", a.Rungs[0].Key: string(raw),
	}}
	segments := &testSegments{fakePlaybackStore: store}
	h := NewPlaybackHandler(segments)
	h.EnableEncryption(master, true)
	r := gin.New()
	r.GET("/renditions/*key", func(c *gin.Context) {
		if c.Query("sig") != "test" {
			c.AbortWithStatus(403)
			return
		}
		c.File(filepath.Join(dir, path.Base(c.Param("key"))))
	})
	r.Use(withErrorMapping(), func(c *gin.Context) {
		switch c.GetHeader("Authorization") {
		case "owner":
			httpx.SetCallerID(c, a.OwnerID)
		case "other":
			httpx.SetCallerID(c, uuid.New())
		case "ingest":
			httpx.SetCallerID(c, a.OwnerID)
			httpx.SetScopes(c, []string{"ingest"})
		}
	})
	group := r.Group("/api/v1/videos/:id")
	group.POST("/playback-sessions", h.Session)
	group.GET("/master.m3u8", h.Master)
	group.GET("/variants/:rung/index.m3u8", h.Variant)
	group.GET("/variants/:rung/keys/:key", h.Key)
	base := "/api/v1/videos/" + a.ID.String() + "/"
	request := func(method, route, auth, cookie string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, base+route, nil)
		req.Header.Set("Authorization", auth)
		if cookie != "" {
			req.AddCookie(&http.Cookie{Name: sessionCookie, Value: cookie})
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s: got %d, want %d", route, w.Code, want)
		}
		return w
	}
	post := request("POST", "playback-sessions", "owner", "", 201)
	res := post.Result()
	defer res.Body.Close()
	cookie := res.Cookies()[0]
	if !cookie.Secure || !cookie.HttpOnly || cookie.Path != base || cookie.SameSite != http.SameSiteStrictMode {
		t.Fatal("unsafe session cookie")
	}
	variant := "variants/360p/"
	keyURL := variant + "keys/" + id
	request("GET", keyURL, "owner", "", 401)
	request("GET", keyURL, "owner", cookie.Value+"00", 401)
	request("GET", keyURL, "other", cookie.Value, 404)
	request("GET", keyURL, "ingest", cookie.Value, 403)
	request("GET", keyURL, "", cookie.Value, 401)
	request("GET", keyURL+"x", "owner", cookie.Value, 404)
	request("GET", variant+"index.m3u8", "owner", "", 401)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	httpx.SetCallerID(c, a.OwnerID)
	expired := "1.expired"
	request("GET", keyURL, "owner", expired+"."+hex.EncodeToString(h.signature(c, a, expired)), 401)
	a.PipelineVersion++
	request("GET", keyURL, "owner", cookie.Value, 401)
	a.PipelineVersion--
	got := request("GET", keyURL, "owner", cookie.Value, 200)
	if got.Body.Len() != 16 || !strings.Contains(got.Header().Get("Cache-Control"), "no-store") {
		t.Fatal("incorrect key response")
	}
	playlist := request("GET", variant+"index.m3u8", "owner", cookie.Value, 200).Body.String()
	if !strings.Contains(playlist, "keys/"+id) || !strings.Contains(playlist, "attempt-2/seg_") || !bytes.Equal(got.Body.Bytes(), transcode.ContentKey(runner.RenditionSecret, strings.TrimSuffix(id, ".bin"))) {
		t.Fatal("invalid served playlist")
	}
	if request("GET", "master.m3u8", "owner", "", 200).Header().Get("Set-Cookie") == "" {
		t.Fatal("master did not issue session")
	}
	if err := exec.CommandContext(t.Context(), "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-i", filepath.Join(dir, "seg_00000.ts"), "-frames:v", "5", "-f", "null", "-").Run(); err == nil {
		t.Fatal("ciphertext decoded as plaintext")
	}
	// Test credentials only, served over a loopback test socket.
	// Publish the fixture URL before the HTTP goroutine can read it.
	server := httptest.NewUnstartedServer(r)
	segments.origin = "http://" + server.Listener.Addr().String()
	server.Start()
	// Explicit headers avoid version-specific FFmpeg cookie matching on IP
	// literals. This fixture serves all requests on the same loopback origin.
	headers := "Authorization: owner\r\nCookie: " + sessionCookie + "=" + cookie.Value + "\r\n"
	cmd := exec.CommandContext(t.Context(), "ffmpeg", "-nostdin", "-v", "error", "-xerror",
		"-headers", headers, "-i", server.URL+base+variant+"index.m3u8",
		"-map", "0:v:0", "-f", "null", "-")
	out, err := cmd.CombinedOutput()
	server.Close()
	if err != nil {
		t.Fatalf("authorized decode: %v %s", err, out)
	}
	store.objects[a.Rungs[0].Key] = "#EXTM3U\nseg_00000.ts\n"
	request("GET", variant+"index.m3u8", "owner", cookie.Value, 500)
}
