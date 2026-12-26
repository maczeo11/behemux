package main

import (
	"context"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"net"
	"strconv"
	"time"
)

var incrementWindow = redis.NewScript(`
local count = redis.call("INCR", KEYS[1])
if count == 1 then redis.call("EXPIRE", KEYS[1], 60) end
return {count, redis.call("TTL", KEYS[1])}
`)

// Bound public writes per peer across API replicas. Worker leases and
// playback reads stay independent of Redis availability.
func rateLimit(db redis.Scripter, limit int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.Method == "GET" {
			return
		}
		peer, _, err := net.SplitHostPort(c.Request.RemoteAddr)
		if err != nil {
			peer = c.Request.RemoteAddr
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 250*time.Millisecond)
		defer cancel()
		result, err := incrementWindow.Run(ctx, db, []string{"behemux:writes:" + peer}).Int64Slice()
		if err != nil {
			return
		} // Redis is optional. Readiness reports degradation.
		if result[0] > limit {
			c.Header("Retry-After", strconv.FormatInt(max(1, result[1]), 10))
			c.AbortWithStatusJSON(429, gin.H{"error": "rate limit exceeded"})
		}
	}
}
