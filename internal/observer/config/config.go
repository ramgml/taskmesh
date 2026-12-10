// Package config loads and validates the taskmesh-observer configuration.
//
// Invalid configuration MUST fail before a listener is opened. The observer
// runtime uses one database DSN: it reads the TaskMesh views and writes the
// observer outbox in the same pool (OBS-012e). The migrator DSN is required
// only by the "migrate" command.
package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Mode selects the required parts of the configuration.
type Mode string

const (
	// ModeServe is the default runtime mode.
	ModeServe Mode = "serve"
	// ModeMigrate applies the observer migrations and exits.
	ModeMigrate Mode = "migrate"
	// ModeAdmin runs a local administrative CLI command.
	ModeAdmin Mode = "admin"
)

// MinAdminSecretLength is the minimum length of the local admin secret.
const MinAdminSecretLength = 32

// MaxClaimTTL is the upper bound of a dispatch claim lease (STORE-017).
const MaxClaimTTL = 2 * time.Hour

// MinClaimTTL is the lower bound of a dispatch claim lease (OBS-IMP-007).
const MinClaimTTL = time.Minute

// Config is the validated observer configuration.
type Config struct {
	HTTP     HTTPConfig
	Database DatabaseConfig
	Admin    AdminConfig
	// ClaimTTL is the default lease of a dispatch claim.
	ClaimTTL time.Duration
	// SnapshotTTL is the retention of a materialized snapshot version.
	SnapshotTTL time.Duration
	// Poll drives the background TaskMesh reconciliation.
	Poll PollConfig
	// API bounds request bodies and the per-consumer rate limit.
	API     LimitsConfig
	Logging LoggingConfig
}

// PollConfig configures the background reconcile loop.
type PollConfig struct {
	// Interval is the delay between two poll runs.
	Interval time.Duration
	// Batch bounds the audit records and tasks processed in one transaction.
	Batch int
}

// LimitsConfig configures the consumer API guards.
type LimitsConfig struct {
	// BodyLimitBytes is the request body limit (API-008).
	BodyLimitBytes int64
	// RateLimitPerMinute is the per-consumer token bucket rate.
	RateLimitPerMinute int
	// IPRateLimitPerMinute is the pre-authentication token bucket rate per
	// remote address. Zero disables it.
	IPRateLimitPerMinute int
}

// HTTPConfig configures the public and the administrative listeners.
type HTTPConfig struct {
	// Addr is the public listen address.
	Addr string
	// AdminAddr is the loopback administrative listen address.
	AdminAddr string
	// ReadTimeout bounds reading a request.
	ReadTimeout time.Duration
	// WriteTimeout bounds writing a response.
	WriteTimeout time.Duration
	// IdleTimeout bounds keep-alive connections.
	IdleTimeout time.Duration
	// ShutdownTimeout bounds the graceful shutdown.
	ShutdownTimeout time.Duration
}

// DatabaseConfig configures the PostgreSQL connection.
type DatabaseConfig struct {
	// DSN is the observer runtime connection string.
	DSN string
	// MigrateDSN is the taskmesh_observer_migrator connection string.
	MigrateDSN string
	// TaskMeshSchema is the schema holding the observer views.
	TaskMeshSchema string
	// MaxConns bounds the pool size.
	MaxConns int32
	// MinConns is the minimum pooled connection count.
	MinConns int32
	// ConnectTimeout bounds the initial connection attempt.
	ConnectTimeout time.Duration
}

// LoggingConfig configures structured logging.
type LoggingConfig struct {
	// Level is the minimum log level: debug, info, warn or error.
	Level string
	// Format is "json" or "text".
	Format string
}

// AdminConfig configures the local administrative interface (DEP-OBS-011).
//
// Administrative access is local only: the CLI runs on the observer host and
// uses the runtime DSN, never a consumer token. The optional Unix socket and
// the admin secret are separate from every consumer credential.
type AdminConfig struct {
	// Secret is the local admin secret. It MUST be supplied through the
	// environment and MUST NOT be passed as a command line argument.
	Secret string
	// SocketPath is an optional absolute path of the local admin Unix
	// socket.
	SocketPath string
}

// Default returns the default configuration.
func Default() Config {
	return Config{
		HTTP: HTTPConfig{
			Addr:            "127.0.0.1:8091",
			AdminAddr:       "127.0.0.1:9091",
			ReadTimeout:     30 * time.Second,
			WriteTimeout:    60 * time.Second,
			IdleTimeout:     120 * time.Second,
			ShutdownTimeout: 20 * time.Second,
		},
		Database: DatabaseConfig{
			TaskMeshSchema: "public",
			MaxConns:       20,
			MinConns:       2,
			ConnectTimeout: 10 * time.Second,
		},
		ClaimTTL:    30 * time.Minute,
		SnapshotTTL: 24 * time.Hour,
		Poll: PollConfig{
			Interval: 5 * time.Second,
			Batch:    100,
		},
		API: LimitsConfig{
			BodyLimitBytes:       65536,
			RateLimitPerMinute:   600,
			IPRateLimitPerMinute: 120,
		},
		Logging: LoggingConfig{Level: "info", Format: "json"},
	}
}

// Load reads the configuration of the given mode from the environment.
func Load(mode Mode) (Config, error) {
	return LoadFrom(mode, os.LookupEnv)
}

// LookupFunc reads an environment variable.
type LookupFunc func(string) (string, bool)

// LoadFrom reads the configuration from the given lookup function.
func LoadFrom(mode Mode, lookup LookupFunc) (Config, error) {
	cfg := Default()
	var errs []error

	str := func(name string, target *string) {
		if value, ok := lookup("TASKMESH_OBSERVER_" + name); ok {
			*target = value
		}
	}
	dur := func(name string, target *time.Duration) {
		value, ok := lookup("TASKMESH_OBSERVER_" + name)
		if !ok {
			return
		}
		parsed, err := time.ParseDuration(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_OBSERVER_%s: %w", name, err))
			return
		}
		*target = parsed
	}
	num32 := func(name string, target *int32) {
		value, ok := lookup("TASKMESH_OBSERVER_" + name)
		if !ok {
			return
		}
		parsed, err := strconv.ParseInt(value, 10, 32)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_OBSERVER_%s: %w", name, err))
			return
		}
		*target = int32(parsed)
	}
	integer := func(name string, target *int) {
		value, ok := lookup("TASKMESH_OBSERVER_" + name)
		if !ok {
			return
		}
		parsed, err := strconv.Atoi(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_OBSERVER_%s: %w", name, err))
			return
		}
		*target = parsed
	}
	integer64 := func(name string, target *int64) {
		value, ok := lookup("TASKMESH_OBSERVER_" + name)
		if !ok {
			return
		}
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_OBSERVER_%s: %w", name, err))
			return
		}
		*target = parsed
	}

	str("DATABASE_DSN", &cfg.Database.DSN)
	str("MIGRATE_DSN", &cfg.Database.MigrateDSN)
	str("TASKMESH_SCHEMA", &cfg.Database.TaskMeshSchema)
	num32("DB_MAX_CONNS", &cfg.Database.MaxConns)
	num32("DB_MIN_CONNS", &cfg.Database.MinConns)
	dur("DB_CONNECT_TIMEOUT", &cfg.Database.ConnectTimeout)

	str("ADMIN_SECRET", &cfg.Admin.Secret)
	str("ADMIN_SOCKET", &cfg.Admin.SocketPath)

	str("HTTP_ADDR", &cfg.HTTP.Addr)
	str("ADMIN_ADDR", &cfg.HTTP.AdminAddr)
	dur("HTTP_READ_TIMEOUT", &cfg.HTTP.ReadTimeout)
	dur("HTTP_WRITE_TIMEOUT", &cfg.HTTP.WriteTimeout)
	dur("HTTP_IDLE_TIMEOUT", &cfg.HTTP.IdleTimeout)
	dur("HTTP_SHUTDOWN_TIMEOUT", &cfg.HTTP.ShutdownTimeout)

	dur("CLAIM_TTL", &cfg.ClaimTTL)
	dur("SNAPSHOT_TTL", &cfg.SnapshotTTL)
	dur("POLL_INTERVAL", &cfg.Poll.Interval)
	integer("POLL_BATCH", &cfg.Poll.Batch)
	integer64("BODY_LIMIT_BYTES", &cfg.API.BodyLimitBytes)
	integer("RATE_LIMIT_PER_MINUTE", &cfg.API.RateLimitPerMinute)
	integer("IP_RATE_LIMIT_PER_MINUTE", &cfg.API.IPRateLimitPerMinute)

	str("LOG_LEVEL", &cfg.Logging.Level)
	str("LOG_FORMAT", &cfg.Logging.Format)

	if err := cfg.validate(mode); err != nil {
		errs = append(errs, err)
	}
	return cfg, errors.Join(errs...)
}

func (c Config) validate(mode Mode) error {
	var errs []error

	if mode == ModeServe && strings.TrimSpace(c.Database.DSN) == "" {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_DATABASE_DSN must not be empty"))
	}
	if mode == ModeAdmin && strings.TrimSpace(c.Database.DSN) == "" {
		// The admin CLI connects with the runtime role and never with a
		// consumer token.
		errs = append(errs, errors.New("TASKMESH_OBSERVER_DATABASE_DSN must not be empty"))
	}
	if mode == ModeMigrate && strings.TrimSpace(c.Database.MigrateDSN) == "" {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_MIGRATE_DSN must not be empty"))
	}
	if mode == ModeAdmin && strings.TrimSpace(c.Admin.Secret) == "" {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_ADMIN_SECRET is required for admin commands"))
	}
	if secret := strings.TrimSpace(c.Admin.Secret); secret != "" && len(secret) < MinAdminSecretLength {
		errs = append(errs, fmt.Errorf(
			"TASKMESH_OBSERVER_ADMIN_SECRET must be at least %d characters", MinAdminSecretLength))
	}
	if c.Admin.SocketPath != "" && !filepath.IsAbs(c.Admin.SocketPath) {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_ADMIN_SOCKET must be an absolute path"))
	}
	if !validSchemaName(c.Database.TaskMeshSchema) {
		errs = append(errs, fmt.Errorf(
			"TASKMESH_OBSERVER_TASKMESH_SCHEMA %q is not a valid schema name", c.Database.TaskMeshSchema))
	}
	if c.Database.MaxConns < 1 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_DB_MAX_CONNS must be at least 1"))
	}
	if c.Database.MinConns < 0 || c.Database.MinConns > c.Database.MaxConns {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_DB_MIN_CONNS must be between 0 and TASKMESH_OBSERVER_DB_MAX_CONNS"))
	}
	if c.Database.ConnectTimeout <= 0 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_DB_CONNECT_TIMEOUT must be positive"))
	}

	if !validAddress(c.HTTP.Addr) {
		errs = append(errs, fmt.Errorf(
			"TASKMESH_OBSERVER_HTTP_ADDR %q is not a valid host:port address", c.HTTP.Addr))
	}
	if !validAddress(c.HTTP.AdminAddr) {
		errs = append(errs, fmt.Errorf(
			"TASKMESH_OBSERVER_ADMIN_ADDR %q is not a valid host:port address", c.HTTP.AdminAddr))
	} else if !loopbackAddress(c.HTTP.AdminAddr) {
		// Readiness MUST NOT be reachable through the consumer API or a
		// public interface (DEP-OBS-007).
		errs = append(errs, fmt.Errorf(
			"TASKMESH_OBSERVER_ADMIN_ADDR %q must be a loopback address", c.HTTP.AdminAddr))
	}
	if c.HTTP.ReadTimeout <= 0 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_HTTP_READ_TIMEOUT must be positive"))
	}
	if c.HTTP.WriteTimeout <= 0 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_HTTP_WRITE_TIMEOUT must be positive"))
	}
	if c.HTTP.IdleTimeout < 0 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_HTTP_IDLE_TIMEOUT must not be negative"))
	}
	if c.HTTP.ShutdownTimeout <= 0 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_HTTP_SHUTDOWN_TIMEOUT must be positive"))
	}

	if c.ClaimTTL < MinClaimTTL || c.ClaimTTL > MaxClaimTTL {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_CLAIM_TTL must be between 1m and 2h"))
	}
	if c.SnapshotTTL <= 0 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_SNAPSHOT_TTL must be positive"))
	}
	if c.Poll.Interval <= 0 {
		errs = append(errs, errors.New("TASKMESH_OBSERVER_POLL_INTERVAL must be positive"))
	}
	if c.Poll.Batch < 1 || c.Poll.Batch > 1000 {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_POLL_BATCH must be between 1 and 1000"))
	}
	if c.API.BodyLimitBytes < 1024 || c.API.BodyLimitBytes > 262144 {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_BODY_LIMIT_BYTES must be between 1024 and 262144"))
	}
	if c.API.RateLimitPerMinute <= 0 {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_RATE_LIMIT_PER_MINUTE must be positive"))
	}
	if c.API.IPRateLimitPerMinute < 0 {
		errs = append(errs, errors.New(
			"TASKMESH_OBSERVER_IP_RATE_LIMIT_PER_MINUTE must not be negative"))
	}

	if !validLogLevel(c.Logging.Level) {
		errs = append(errs, fmt.Errorf(
			"TASKMESH_OBSERVER_LOG_LEVEL %q is not supported", c.Logging.Level))
	}
	if c.Logging.Format != "json" && c.Logging.Format != "text" {
		errs = append(errs, fmt.Errorf(
			"TASKMESH_OBSERVER_LOG_FORMAT %q is not supported", c.Logging.Format))
	}

	return errors.Join(errs...)
}

// validAddress accepts a host:port address; the port may be zero, which the
// test harness uses to bind a free port.
func validAddress(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	if strings.TrimSpace(host) == "" && port == "" {
		return false
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		return false
	}
	return number >= 0 && number <= 65535
}

// loopbackAddress reports whether the host part of the address is bound to the
// loopback interface. The administrative listener must stay local.
func loopbackAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// validSchemaName rejects anything that is not a plain PostgreSQL identifier.
// The schema is interpolated in readiness queries, so the validation is a
// safety boundary, not only a formatting check.
func validSchemaName(name string) bool {
	if name == "" || len(name) > 63 {
		return false
	}
	for i, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_':
		case i > 0 && (r >= '0' && r <= '9' || r == '$'):
		default:
			return false
		}
	}
	return true
}

func validLogLevel(level string) bool {
	switch strings.ToLower(level) {
	case "debug", "info", "warn", "error":
		return true
	default:
		return false
	}
}
