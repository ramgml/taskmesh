package config

import (
	"strings"
	"testing"
	"time"
)

func lookupFrom(values map[string]string) LookupFunc {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}

	if cfg.HTTP.Addr != "127.0.0.1:8091" {
		t.Errorf("HTTP_ADDR = %q", cfg.HTTP.Addr)
	}
	if cfg.HTTP.AdminAddr != "127.0.0.1:9091" {
		t.Errorf("ADMIN_ADDR = %q", cfg.HTTP.AdminAddr)
	}
	if cfg.Database.TaskMeshSchema != "public" {
		t.Errorf("TASKMESH_SCHEMA = %q", cfg.Database.TaskMeshSchema)
	}
	if cfg.ClaimTTL != 30*time.Minute {
		t.Errorf("CLAIM_TTL = %s", cfg.ClaimTTL)
	}
	if cfg.SnapshotTTL != 24*time.Hour {
		t.Errorf("SNAPSHOT_TTL = %s", cfg.SnapshotTTL)
	}
	if cfg.Database.MaxConns != 20 || cfg.Database.MinConns != 2 {
		t.Errorf("pool defaults = %d/%d", cfg.Database.MaxConns, cfg.Database.MinConns)
	}
	if cfg.Logging.Level != "info" || cfg.Logging.Format != "json" {
		t.Errorf("logging defaults = %s/%s", cfg.Logging.Level, cfg.Logging.Format)
	}
}

func TestLoadRequiresDatabaseDSN(t *testing.T) {
	_, err := LoadFrom(ModeServe, lookupFrom(nil))
	if err == nil || !strings.Contains(err.Error(), "TASKMESH_OBSERVER_DATABASE_DSN") {
		t.Fatalf("LoadFrom without DSN = %v, want a DATABASE_DSN error", err)
	}
}

func TestLoadRequiresMigrateDSNInMigrateMode(t *testing.T) {
	values := map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
	}
	_, err := LoadFrom(ModeMigrate, lookupFrom(values))
	if err == nil || !strings.Contains(err.Error(), "TASKMESH_OBSERVER_MIGRATE_DSN") {
		t.Fatalf("LoadFrom in migrate mode without MIGRATE_DSN = %v", err)
	}

	values["TASKMESH_OBSERVER_MIGRATE_DSN"] = "postgres://migrator@127.0.0.1/taskmesh"
	if _, err := LoadFrom(ModeMigrate, lookupFrom(values)); err != nil {
		t.Fatalf("LoadFrom in migrate mode: %v", err)
	}

	// The migrate command runs with the migrator DSN only.
	delete(values, "TASKMESH_OBSERVER_DATABASE_DSN")
	if _, err := LoadFrom(ModeMigrate, lookupFrom(values)); err != nil {
		t.Fatalf("LoadFrom in migrate mode with only the migrator DSN: %v", err)
	}

	// The serve mode does not require the migrator DSN.
	values["TASKMESH_OBSERVER_DATABASE_DSN"] = "postgres://observer@127.0.0.1/taskmesh"
	delete(values, "TASKMESH_OBSERVER_MIGRATE_DSN")
	if _, err := LoadFrom(ModeServe, lookupFrom(values)); err != nil {
		t.Fatalf("LoadFrom in serve mode: %v", err)
	}
}

func TestLoadRejectsClaimTTLAboveMaximum(t *testing.T) {
	_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
		"TASKMESH_OBSERVER_CLAIM_TTL":    "3h",
	}))
	if err == nil || !strings.Contains(err.Error(), "CLAIM_TTL") {
		t.Fatalf("LoadFrom with a 3h claim TTL = %v, want a CLAIM_TTL error", err)
	}
}

func TestLoadClaimTTLBounds(t *testing.T) {
	// Below the 1m minimum the claim could expire before the client sees the
	// response, so the configuration rejects it (STORE-017).
	for _, value := range []string{"30s", "0s", "-1m"} {
		_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
			"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
			"TASKMESH_OBSERVER_CLAIM_TTL":    value,
		}))
		if err == nil || !strings.Contains(err.Error(), "CLAIM_TTL") {
			t.Fatalf("LoadFrom with CLAIM_TTL=%s = %v, want a CLAIM_TTL error", value, err)
		}
	}

	// Both bounds are accepted, and the value is parsed as a duration.
	for value, want := range map[string]time.Duration{
		"1m": time.Minute,
		"2h": 2 * time.Hour,
	} {
		cfg, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
			"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
			"TASKMESH_OBSERVER_CLAIM_TTL":    value,
		}))
		if err != nil {
			t.Fatalf("LoadFrom with CLAIM_TTL=%s: %v", value, err)
		}
		if cfg.ClaimTTL != want {
			t.Fatalf("CLAIM_TTL=%s loaded as %s, want %s", value, cfg.ClaimTTL, want)
		}
	}
}

func TestLoadRejectsInvalidAddress(t *testing.T) {
	for _, name := range []string{
		"TASKMESH_OBSERVER_HTTP_ADDR",
		"TASKMESH_OBSERVER_ADMIN_ADDR",
	} {
		_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
			"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
			name:                             "not-an-address",
		}))
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("LoadFrom with %s=not-an-address = %v", name, err)
		}
	}
}

func TestLoadRejectsNonLoopbackAdminAddress(t *testing.T) {
	_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
		"TASKMESH_OBSERVER_ADMIN_ADDR":   "0.0.0.0:9091",
	}))
	if err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("LoadFrom with a public admin address = %v", err)
	}
}

func TestLoadRejectsInvalidTaskMeshSchema(t *testing.T) {
	_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN":    "postgres://observer@127.0.0.1/taskmesh",
		"TASKMESH_OBSERVER_TASKMESH_SCHEMA": "public; DROP SCHEMA public",
	}))
	if err == nil || !strings.Contains(err.Error(), "TASKMESH_SCHEMA") {
		t.Fatalf("LoadFrom with an invalid schema = %v", err)
	}
}

func TestLoadAdminRequiresLocalSecret(t *testing.T) {
	values := map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
	}

	_, err := LoadFrom(ModeAdmin, lookupFrom(values))
	if err == nil || !strings.Contains(err.Error(), "TASKMESH_OBSERVER_ADMIN_SECRET") {
		t.Fatalf("admin load without a secret = %v", err)
	}

	values["TASKMESH_OBSERVER_ADMIN_SECRET"] = "short"
	_, err = LoadFrom(ModeAdmin, lookupFrom(values))
	if err == nil || !strings.Contains(err.Error(), "at least 32") {
		t.Fatalf("admin load with a short secret = %v", err)
	}

	values["TASKMESH_OBSERVER_ADMIN_SECRET"] = strings.Repeat("a", 32)
	if _, err := LoadFrom(ModeAdmin, lookupFrom(values)); err != nil {
		t.Fatalf("admin load with a valid secret: %v", err)
	}
}

func TestLoadRejectsRelativeAdminSocket(t *testing.T) {
	_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
		"TASKMESH_OBSERVER_ADMIN_SOCKET": "run/observer.sock",
	}))
	if err == nil || !strings.Contains(err.Error(), "TASKMESH_OBSERVER_ADMIN_SOCKET") {
		t.Fatalf("LoadFrom with a relative admin socket = %v", err)
	}
}

func TestLoadRuntimeDefaults(t *testing.T) {
	cfg, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.Poll.Interval != 5*time.Second || cfg.Poll.Batch != 100 {
		t.Fatalf("poll defaults = %s/%d", cfg.Poll.Interval, cfg.Poll.Batch)
	}
	if cfg.API.BodyLimitBytes != 65536 || cfg.API.RateLimitPerMinute != 600 ||
		cfg.API.IPRateLimitPerMinute != 120 {
		t.Fatalf("api defaults = %d/%d/%d", cfg.API.BodyLimitBytes,
			cfg.API.RateLimitPerMinute, cfg.API.IPRateLimitPerMinute)
	}
}

func TestLoadRuntimeSettings(t *testing.T) {
	cfg, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN":             "postgres://observer@127.0.0.1/taskmesh",
		"TASKMESH_OBSERVER_POLL_INTERVAL":            "2s",
		"TASKMESH_OBSERVER_POLL_BATCH":               "250",
		"TASKMESH_OBSERVER_BODY_LIMIT_BYTES":         "131072",
		"TASKMESH_OBSERVER_RATE_LIMIT_PER_MINUTE":    "120",
		"TASKMESH_OBSERVER_IP_RATE_LIMIT_PER_MINUTE": "60",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.Poll.Interval != 2*time.Second || cfg.Poll.Batch != 250 {
		t.Fatalf("poll = %s/%d", cfg.Poll.Interval, cfg.Poll.Batch)
	}
	if cfg.API.BodyLimitBytes != 131072 || cfg.API.RateLimitPerMinute != 120 ||
		cfg.API.IPRateLimitPerMinute != 60 {
		t.Fatalf("api = %d/%d/%d", cfg.API.BodyLimitBytes,
			cfg.API.RateLimitPerMinute, cfg.API.IPRateLimitPerMinute)
	}
}

func TestLoadIPRateLimitZeroDisables(t *testing.T) {
	cfg, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN":             "postgres://observer@127.0.0.1/taskmesh",
		"TASKMESH_OBSERVER_IP_RATE_LIMIT_PER_MINUTE": "0",
	}))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.API.IPRateLimitPerMinute != 0 {
		t.Fatalf("ip rate limit = %d, want 0", cfg.API.IPRateLimitPerMinute)
	}
}

func TestLoadRuntimeSettingsBounds(t *testing.T) {
	cases := map[string]string{
		"TASKMESH_OBSERVER_POLL_INTERVAL":            "0s",
		"TASKMESH_OBSERVER_POLL_BATCH":               "0",
		"TASKMESH_OBSERVER_BODY_LIMIT_BYTES":         "1023",
		"TASKMESH_OBSERVER_RATE_LIMIT_PER_MINUTE":    "0",
		"TASKMESH_OBSERVER_IP_RATE_LIMIT_PER_MINUTE": "-1",
	}
	for name, value := range cases {
		_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
			"TASKMESH_OBSERVER_DATABASE_DSN": "postgres://observer@127.0.0.1/taskmesh",
			name:                             value,
		}))
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("LoadFrom with %s=%s = %v", name, value, err)
		}
	}

	_, err := LoadFrom(ModeServe, lookupFrom(map[string]string{
		"TASKMESH_OBSERVER_DATABASE_DSN":     "postgres://observer@127.0.0.1/taskmesh",
		"TASKMESH_OBSERVER_BODY_LIMIT_BYTES": "262145",
	}))
	if err == nil || !strings.Contains(err.Error(), "TASKMESH_OBSERVER_BODY_LIMIT_BYTES") {
		t.Fatalf("LoadFrom with an oversized body limit = %v", err)
	}
}
