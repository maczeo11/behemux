//go:build integration

package main

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"net/http/httptest"
	"os"
	"testing"
)

func TestSharedWriteLimit(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR")
	}
	db := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = db.Close() }()
	peer := uuid.NewString()
	for i, method := range []string{"POST", "GET", "POST", "DELETE"} {
		r := gin.New()
		r.Use(rateLimit(db, 2))
		r.Any("/", func(c *gin.Context) { c.Status(204) })
		w := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/", nil)
		req.RemoteAddr = peer + ":9000"
		r.ServeHTTP(w, req)
		if i == 3 {
			if w.Code != 429 || w.Header().Get("Retry-After") == "" {
				t.Fatalf("limit response %v", w)
			}
		} else if w.Code != 204 {
			t.Fatalf("request %d returned %d", i, w.Code)
		}
	}
}
