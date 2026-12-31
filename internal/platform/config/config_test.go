package config

import (
	"strings"
	"testing"
	"time"
)

func validConfig(env string) Config {
	return Config{
		Host: "127.0.0.1", HLSMasterHex: strings.Repeat("ab", 32), S3: S3{Endpoint: "https://store.test", PublicEndpoint: "https://cdn.test"},
		Env: env, OutboxPollInterval: 2 * time.Second,
		JWT: JWT{
			AccessSecret: strings.Repeat("a", 32),
		},
		Transcode: Transcode{Concurrency: 1},
	}
}

func TestValidate_DevIdentityHeaderOnlyInDevelopment(t *testing.T) {
	for _, env := range []string{"production", "staging", ""} {
		c := validConfig(env)
		c.Auth.AllowDevIdentityHeader = true
		if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "ALLOW_DEV_IDENTITY_HEADER") {
			t.Errorf("APP_ENV=%q: expected ALLOW_DEV_IDENTITY_HEADER to be refused, got %v", env, err)
		}
	}

	c := validConfig("development")
	c.Auth.AllowDevIdentityHeader = true
	if err := c.Validate(); err != nil {
		t.Fatalf("development should allow the dev header: %v", err)
	}
}

func TestValidate_DemoLoginAllowedInProduction(t *testing.T) {
	c := validConfig("production")
	c.Auth.DemoLogin = true
	if err := c.Validate(); err != nil {
		t.Fatalf("demo login is an explicit opt-in and valid in production: %v", err)
	}
}

func TestMetricsTokenValidation(t *testing.T) {
	cfg := validConfig("production")
	for _, token := range []string{"short", cfg.JWT.AccessSecret} {
		cfg.MetricsToken = token
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "METRICS_TOKEN") {
			t.Fatal("invalid operator credential accepted")
		}
	}
	cfg.MetricsToken = strings.Repeat("m", 32)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestDispatchInterval(t *testing.T) {
	c := validConfig("development")
	c.OutboxPollInterval = 0
	if err := c.Validate(); err == nil {
		t.Fatal("accepted busy loop")
	}
	c.OutboxPollInterval = 250 * time.Millisecond
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}
