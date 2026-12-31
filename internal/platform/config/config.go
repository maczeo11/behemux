// Package config parses environment into a typed struct at boot.
package config

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/url"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	HLSMasterHex       string        `env:"HLS_MASTER_KEY"`
	OutboxPollInterval time.Duration `env:"OUTBOX_POLL_INTERVAL" envDefault:"2s"`
	MetricsToken       string        `env:"METRICS_TOKEN"`
	Env                string        `env:"APP_ENV" envDefault:"development"`
	Port               int           `env:"PORT"    envDefault:"8080"`
	// Host is the interface the API listens on. Behind a TLS proxy on the same
	// machine, set it to 127.0.0.1 so the plain-HTTP port is not reachable
	// from outside. Empty listens on every interface.
	Host string `env:"HTTP_HOST"`

	Auth      Auth
	Postgres  Postgres
	Redis     Redis
	NATS      NATS
	S3        S3
	JWT       JWT
	Transcode Transcode
}

type Auth struct {
	// AllowDevIdentityHeader lets an X-User-ID header stand in for a token, so
	// the API can be poked with curl without minting one. Anyone can set a
	// header, so Validate refuses this outside development.
	AllowDevIdentityHeader bool `env:"ALLOW_DEV_IDENTITY_HEADER" envDefault:"false"`

	// DemoLogin exposes POST /api/v1/auth/demo, which issues real tokens for
	// the fixed demo accounts and nothing else.
	DemoLogin bool `env:"DEMO_LOGIN_ENABLED" envDefault:"false"`

	// FirebaseProjectID enables POST /api/v1/auth/firebase when non-empty.
	FirebaseProjectID string `env:"FIREBASE_PROJECT_ID"`

	// AllowedOrigins restricts browser CORS origins.
	AllowedOrigins []string `env:"CORS_ALLOWED_ORIGINS" envSeparator:"," envDefault:"http://localhost:5173,http://localhost:3000,http://127.0.0.1:5173"`
}

type Postgres struct {
	DSN      string `env:"POSTGRES_DSN,required"`
	MaxConns int32  `env:"POSTGRES_MAX_CONNS" envDefault:"10"`
}

type Redis struct {
	Addr string `env:"REDIS_ADDR" envDefault:"localhost:6379"`
	DB   int    `env:"REDIS_DB"   envDefault:"0"`
}

type NATS struct {
	Replicas int           `env:"NATS_REPLICAS" envDefault:"1"`
	MaxBytes int64         `env:"NATS_MAX_BYTES" envDefault:"10737418240"`
	MaxAge   time.Duration `env:"NATS_MAX_AGE" envDefault:"168h"`
	URL      string        `env:"NATS_URL"    envDefault:"nats://localhost:4222"`
	Stream   string        `env:"NATS_STREAM" envDefault:"BEHEMUX_EVENTS"`
}

type S3 struct {
	Endpoint        string `env:"S3_ENDPOINT" envDefault:"http://localhost:9000"`
	PublicEndpoint  string `env:"S3_PUBLIC_ENDPOINT" envDefault:"http://localhost:9000"`
	AccessKey       string `env:"S3_ACCESS_KEY,required"`
	SecretKey       string `env:"S3_SECRET_KEY,required"`
	Region          string `env:"S3_REGION" envDefault:"us-east-1"`
	BucketOriginals string `env:"S3_BUCKET_ORIGINALS" envDefault:"behemux-originals"`
}

type JWT struct {
	AccessSecret string `env:"JWT_ACCESS_SECRET,required"`
}

type Transcode struct {
	Mode        string `env:"TRANSCODE_MODE" envDefault:"agent"`
	Concurrency int    `env:"TRANSCODE_CONCURRENCY" envDefault:"2"`
	TmpDir      string `env:"TRANSCODE_TMP_DIR"     envDefault:"./tmp/transcode"`
}

func (c Config) IsProduction() bool { return c.Env == "production" }

// HLSMaster is called after Validate. Empty enables legacy development mode.
func (c Config) HLSMaster() []byte {
	key, _ := hex.DecodeString(c.HLSMasterHex)
	return key
}

// Validate checks that required config values make sense.
func (c Config) Validate() error { return c.validate(true) }

func (c Config) validate(media bool) error {
	var errs []error
	if (media && c.IsProduction()) || c.HLSMasterHex != "" {
		key, err := hex.DecodeString(c.HLSMasterHex)
		if err != nil || len(key) != 32 || c.HLSMasterHex == c.JWT.AccessSecret || c.HLSMasterHex == c.MetricsToken {
			errs = append(errs, errors.New("HLS_MASTER_KEY must be a dedicated 32-byte hex secret"))
		}
	}
	if media && c.IsProduction() {
		if c.Host != "127.0.0.1" && c.Host != "::1" {
			errs = append(errs, errors.New("HTTP_HOST must be loopback behind the local TLS proxy"))
		}
		for name, endpoint := range map[string]string{"S3_ENDPOINT": c.S3.Endpoint, "S3_PUBLIC_ENDPOINT": c.S3.PublicEndpoint} {
			u, err := url.Parse(endpoint)
			if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil {
				errs = append(errs, fmt.Errorf("%s must use HTTPS", name))
			}
		}
	}
	if c.OutboxPollInterval < 50*time.Millisecond {
		errs = append(errs, errors.New("OUTBOX_POLL_INTERVAL must be at least 50ms"))
	}
	if c.MetricsToken != "" && (len(c.MetricsToken) < 32 || c.MetricsToken == c.JWT.AccessSecret) {
		errs = append(errs, errors.New("METRICS_TOKEN must be a dedicated secret of at least 32 bytes"))
	}
	if c.NATS.Stream != "" && (c.NATS.Replicas < 1 || c.NATS.Replicas > 5 || c.NATS.MaxBytes <= 0 || c.NATS.MaxAge < 2*time.Minute) {
		errs = append(errs, errors.New("NATS requires 1-5 replicas, positive max bytes and max age >= 2m"))
	}

	if len(c.JWT.AccessSecret) < 32 {
		errs = append(errs, errors.New("JWT_ACCESS_SECRET must be at least 32 bytes"))
	}
	if mode := c.Transcode.Mode; mode != "" && mode != "direct" && mode != "agent" {
		errs = append(errs, errors.New("TRANSCODE_MODE must be agent or direct"))
	}
	if c.Transcode.Concurrency < 1 {
		errs = append(errs, errors.New("TRANSCODE_CONCURRENCY must be >= 1"))
	}
	if c.Auth.AllowDevIdentityHeader && c.Env != "development" {
		errs = append(errs, errors.New("ALLOW_DEV_IDENTITY_HEADER is only allowed when APP_ENV=development"))
	}
	return errors.Join(errs...)
}

// MustLoad parses env and exits if invalid.
func MustLoad() Config { return load(true) }

// MustLoadInfrastructure avoids requiring media secrets on the dispatcher and migration CLI.
func MustLoadInfrastructure() Config { return load(false) }

func load(media bool) Config {
	// .env is optional — production sets env vars directly
	_ = godotenv.Load()

	var c Config
	if err := env.Parse(&c); err != nil {
		log.Fatalf("config: %v", err)
	}
	if err := c.validate(media); err != nil {
		log.Fatalf("config invalid:\n%s", fmt.Sprintf("%v", err))
	}
	return c
}
