package config_test

import (
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/config"
)

func envFrom(values map[string]string) config.LookupFunc {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func TestDefaultConfigIsValid(t *testing.T) {
	cfg := config.Default()
	cfg.Database.DSN = "postgres://localhost/db"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config must be valid: %v", err)
	}
}

func TestLoadRejectsMissingDSN(t *testing.T) {
	_, err := config.LoadFrom(envFrom(map[string]string{}))
	if err == nil {
		t.Fatal("missing DSN must be rejected")
	}
}

func TestLoadRejectsInvalidDuration(t *testing.T) {
	_, err := config.LoadFrom(envFrom(map[string]string{
		"TASKMESH_DATABASE_DSN":      "postgres://localhost/db",
		"TASKMESH_HTTP_READ_TIMEOUT": "not-a-duration",
	}))
	if err == nil {
		t.Fatal("invalid duration must be rejected")
	}
}

func TestLoadReadsValues(t *testing.T) {
	cfg, err := config.LoadFrom(envFrom(map[string]string{
		"TASKMESH_DATABASE_DSN":              "postgres://localhost/db",
		"TASKMESH_HTTP_ADDR":                 ":9999",
		"TASKMESH_DATABASE_MAX_CONNS":        "42",
		"TASKMESH_HTTP_READ_TIMEOUT":         "15s",
		"TASKMESH_LIMITS_MAX_REQUEST_BYTES":  "2048",
		"TASKMESH_LOG_LEVEL":                 "debug",
		"TASKMESH_LOG_FORMAT":                "text",
		"TASKMESH_HTTP_CORS_ALLOWED_ORIGINS": "https://a.example, https://b.example",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}

	if cfg.HTTP.Addr != ":9999" {
		t.Errorf("addr = %q", cfg.HTTP.Addr)
	}
	if cfg.Database.MaxConns != 42 {
		t.Errorf("max conns = %d", cfg.Database.MaxConns)
	}
	if cfg.HTTP.ReadTimeout != 15*time.Second {
		t.Errorf("read timeout = %s", cfg.HTTP.ReadTimeout)
	}
	if cfg.Limits.MaxRequestBytes != 2048 {
		t.Errorf("max request bytes = %d", cfg.Limits.MaxRequestBytes)
	}
	if cfg.Logging.Level != "debug" || cfg.Logging.Format != "text" {
		t.Errorf("logging = %+v", cfg.Logging)
	}
	if len(cfg.HTTP.CORSAllowedOrigins) != 2 {
		t.Errorf("cors origins = %v", cfg.HTTP.CORSAllowedOrigins)
	}
}

func TestValidateRejectsInconsistentLimits(t *testing.T) {
	cfg := config.Default()
	cfg.Database.DSN = "postgres://localhost/db"
	cfg.Artifacts.MaxArtifactBytes = 1 << 30
	cfg.Artifacts.MaxRequestBytes = 1 << 20

	if err := cfg.Validate(); err == nil {
		t.Fatal("artifact size larger than request size must be rejected")
	}
}

func TestValidateRejectsInvalidLogLevel(t *testing.T) {
	cfg := config.Default()
	cfg.Database.DSN = "postgres://localhost/db"
	cfg.Logging.Level = "verbose"

	if err := cfg.Validate(); err == nil {
		t.Fatal("unknown log level must be rejected")
	}
}

func TestValidateRejectsMinConnsAboveMax(t *testing.T) {
	cfg := config.Default()
	cfg.Database.DSN = "postgres://localhost/db"
	cfg.Database.MinConns = 100
	cfg.Database.MaxConns = 10

	if err := cfg.Validate(); err == nil {
		t.Fatal("min conns above max conns must be rejected")
	}
}
