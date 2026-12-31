package main

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestRequireHTTPS(t *testing.T) {
	r := gin.New()
	r.Use(requireHTTPS)
	r.GET("/", func(c *gin.Context) { c.Status(204) })
	for _, tc := range []struct {
		peer, scheme string
		want         int
	}{
		{"127.0.0.1:1234", "", 403}, {"192.0.2.5:1234", "https", 403},
		{"127.0.0.1:1234", "https,http", 403}, {"127.0.0.1:1234", "https", 204},
	} {
		req := httptest.NewRequest("GET", "/", nil)
		req.RemoteAddr = tc.peer
		req.Header.Set("X-Forwarded-Proto", tc.scheme)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("%+v: %d", tc, w.Code)
		}
	}
}
