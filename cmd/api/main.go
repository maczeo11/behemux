package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"

	"github.com/maczeo11/behemux/internal/media"
	"github.com/maczeo11/behemux/internal/observability"
	"github.com/maczeo11/behemux/internal/platform/config"
	"github.com/maczeo11/behemux/internal/platform/events"
	"github.com/maczeo11/behemux/internal/platform/httpx"
	"github.com/maczeo11/behemux/internal/platform/logger"
	"github.com/maczeo11/behemux/internal/platform/objectstore"
	"github.com/maczeo11/behemux/internal/platform/postgres"
	"github.com/maczeo11/behemux/internal/scheduler"
	"github.com/maczeo11/behemux/internal/tenancy"
)

var version = "dev" // overridden with -ldflags "-X main.version=..."

// maxRequestBodyBytes caps JSON bodies. Video bytes go straight to S3 over
// presigned URLs, so nothing legitimate sent to the API comes close to this.
const maxRequestBodyBytes = 1 << 20 // 1MB

func main() {
	cfg := config.MustLoad()
	log := logger.New(cfg.Env, "api", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	pg := postgres.MustConnect(connectCtx, cfg.Postgres.DSN, cfg.Postgres.MaxConns)
	defer pg.Close()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.Redis.Addr, DB: cfg.Redis.DB})
	defer func() { _ = rdb.Close() }()

	if cfg.IsProduction() {
		gin.SetMode(gin.ReleaseMode)
	}
	r := gin.New()
	if cfg.IsProduction() {
		r.Use(requireHTTPS)
	}
	r.Use(gin.Recovery())
	// Security Headers
	r.Use(func(c *gin.Context) {
		c.Header("X-Frame-Options", "DENY")
		c.Header("X-Content-Type-Options", "nosniff")
		c.Header("Referrer-Policy", "strict-origin-when-cross-origin")
		c.Header("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		c.Next()
	})
	r.Use(func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBodyBytes)
		c.Next()
	})

	r.Use(cors.New(corsConfig(cfg.Auth.AllowDevIdentityHeader, cfg.Auth.AllowedOrigins)))
	r.Use(httpx.Middleware(log))
	observability.Register(r, pg, cfg.MetricsToken, log)

	// liveness — no deps, just proves the process is up
	r.GET("/health/live", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "version": version})
	})

	// readiness — postgres required, redis degrades gracefully
	r.GET("/health/ready", func(c *gin.Context) {
		checkCtx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()

		body := gin.H{"postgres": "ok", "redis": "ok"}
		code := http.StatusOK

		if err := pg.Ping(checkCtx); err != nil {
			body["postgres"] = "down"
			code = http.StatusServiceUnavailable
		}
		if err := rdb.Ping(checkCtx).Err(); err != nil {
			body["redis"] = "degraded"
		}
		c.JSON(code, body)
	})

	objStore, err := objectstore.New(objectstore.Config{
		Endpoint:       cfg.S3.Endpoint,
		PublicEndpoint: cfg.S3.PublicEndpoint,
		AccessKey:      cfg.S3.AccessKey,
		SecretKey:      cfg.S3.SecretKey,
		Region:         cfg.S3.Region,
	}, cfg.S3.BucketOriginals)
	if err != nil {
		log.Error("object store", "error", err)
		os.Exit(1)
	}

	uploadStore := media.NewUploadStore(pg, objStore)
	tenancyStore := tenancy.NewStore(pg)
	schedRepo := scheduler.NewRepo(pg)
	if cfg.Transcode.Mode == "direct" {
		uploadStore.UseDirect()
	}
	notifications := scheduler.NewNotifications()
	schedH := scheduler.NewHandler(schedRepo, objStore)
	schedH.HLSMaster = cfg.HLSMaster()
	schedH.Notifications = notifications
	var background sync.WaitGroup
	background.Go(func() {
		events.Run(ctx, cfg.NATS.URL, log, func(ctx context.Context, js jetstream.JetStream) error {
			return notifications.Listen(ctx, js, cfg.NATS.Stream, log)
		})
	})
	background.Go(func() { schedRepo.RunMaintenance(ctx, notifications, objStore, log) })
	defer background.Wait()

	if cfg.Auth.AllowDevIdentityHeader {
		log.Warn("X-User-ID identity header accepted: development only")
	}
	authMW := AuthMiddleware(cfg.JWT.AccessSecret, cfg.Auth.AllowDevIdentityHeader, tenancyStore)
	requireAuth := RequireAuth()

	api := r.Group("/api/v1")
	api.Use(rateLimit(rdb, 240), authMW)
	{
		if cfg.Auth.FirebaseProjectID != "" {
			api.POST("/auth/firebase", HandleFirebaseAuth(pg, cfg.JWT.AccessSecret, NewFirebaseVerifier(cfg.Auth.FirebaseProjectID)))
		}
		if cfg.Auth.DemoLogin {
			log.Info("demo login enabled")
			api.POST("/auth/demo", HandleDemoAuth(pgDemoUsers{pool: pg}, cfg.JWT.AccessSecret))
		}

		tenancyH := tenancy.NewHandler(tenancyStore)
		api.POST("/orgs", requireAuth, tenancyH.CreateOrg)
		api.POST("/orgs/:orgID/keys", requireAuth, tenancyH.CreateAPIKey)
		api.GET("/orgs/:orgID/keys", requireAuth, tenancyH.ListAPIKeys)
		api.DELETE("/orgs/:orgID/keys/:keyID", requireAuth, tenancyH.RevokeAPIKey)

		mediaH := media.NewHandler(uploadStore)
		api.POST("/uploads", requireAuth, mediaH.Presign)
		api.POST("/uploads/:id/complete", requireAuth, mediaH.Complete)

		// Auth-gated HLS playback: the bucket stays private, the API serves
		// only playlists, and every segment URL is short-lived.
		playbackH := media.NewPlaybackHandler(uploadStore)
		if key := cfg.HLSMaster(); len(key) > 0 {
			playbackH.EnableEncryption(key, cfg.IsProduction())
			api.POST("/videos/:id/playback-sessions", requireAuth, playbackH.Session)
			api.GET("/videos/:id/variants/:rung/keys/:key", requireAuth, playbackH.Key)
		}
		api.GET("/videos/:id", requireAuth, playbackH.Status)
		api.GET("/videos/:id/master.m3u8", requireAuth, playbackH.Master)
		api.GET("/videos/:id/variants/:rung/index.m3u8", requireAuth, playbackH.Variant)

		api.POST("/workers/register", requireAuth, schedH.Register)
	}

	workerAPI := r.Group("/api/v1")
	workerAPI.Use(scheduler.WorkerAuthMiddleware(schedRepo))
	{

		workerAPI.POST("/workers/:id/heartbeat", schedH.Heartbeat)
		workerAPI.POST("/workers/:id/claim", schedH.Claim)
		workerAPI.POST("/tasks/:id/presign-upload", schedH.PresignUpload)
		workerAPI.POST("/tasks/:id/heartbeat", schedH.HeartbeatTask)
		workerAPI.POST("/tasks/:id/complete", schedH.CompleteTask)
		workerAPI.POST("/tasks/:id/fail", schedH.FailTask)
	}

	srv := &http.Server{
		Addr:              net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Handler:           r,
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Info("http listening", "addr", srv.Addr, "env", cfg.Env)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "error", err)
		os.Exit(1)
	}
	log.Info("stopped")
}
