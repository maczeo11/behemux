package main

import (
	"net"
	"net/http"

	"github.com/gin-gonic/gin"
)

// Only the local TLS terminator (Caddy) may assert the external scheme.
// Use the socket peer, never ClientIP or X-Forwarded-For.
func requireHTTPS(c *gin.Context) {
	if c.Request.TLS == nil {
		host, _, err := net.SplitHostPort(c.Request.RemoteAddr)
		forwarded := c.Request.Header.Values("X-Forwarded-Proto")
		if err != nil || !net.ParseIP(host).IsLoopback() || len(forwarded) != 1 || forwarded[0] != "https" {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
	}
	c.Next()
}
