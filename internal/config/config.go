// Package config loads and validates the TaskMesh server configuration.
//
// Invalid configuration MUST fail before the listener is opened.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the validated server configuration.
type Config struct {
	// HTTP holds the listener and middleware settings.
	HTTP HTTPConfig
	// Database holds the PostgreSQL connection settings.
	Database DatabaseConfig
	// Artifacts holds the artifact storage settings.
	Artifacts ArtifactConfig
	// Limits holds the request, event and rate limits.
	Limits LimitsConfig
	// Logging holds the structured logging settings.
	Logging LoggingConfig
}

// HTTPConfig configures the HTTP listener.
type HTTPConfig struct {
	// Addr is the listen address, for example ":8080".
	Addr string
	// ReadTimeout bounds reading a request.
	ReadTimeout time.Duration
	// WriteTimeout bounds writing a response.
	WriteTimeout time.Duration
	// IdleTimeout bounds keep-alive connections.
	IdleTimeout time.Duration
	// ShutdownTimeout bounds graceful shutdown.
	ShutdownTimeout time.Duration
	// MCPDisableLocalhostProtection turns off the DNS rebinding protection
	// of the MCP transport. The protection rejects a request whose Host is
	// not a loopback address while the server listens on the loopback: it
	// is meant for a local server only. A published server behind a reverse
	// proxy has to turn it off, otherwise the MCP profile rejects every
	// request with a public host name.
	MCPDisableLocalhostProtection bool
}

// DatabaseConfig configures the PostgreSQL connection.
type DatabaseConfig struct {
	// DSN is the connection string.
	DSN string
	// MaxConns bounds the pool size.
	MaxConns int32
	// MinConns is the minimum pooled connection count.
	MinConns int32
	// ConnectTimeout bounds the initial connection attempt.
	ConnectTimeout time.Duration
	// HealthCheckPeriod is the pool health check interval.
	HealthCheckPeriod time.Duration
	// MaxConnLifetime bounds the lifetime of a pooled connection.
	MaxConnLifetime time.Duration
}

// Artifact backends.
const (
	// ArtifactBackendFilesystem stores content on a local volume (default).
	ArtifactBackendFilesystem = "filesystem"
	// ArtifactBackendS3 stores content in an S3-compatible bucket.
	ArtifactBackendS3 = "s3"
)

// ArtifactConfig configures artifact storage.
type ArtifactConfig struct {
	// Backend selects the content storage: "filesystem" (default) or "s3".
	Backend string
	// RootDir is the directory holding artifact content. Required for the
	// filesystem backend.
	RootDir string
	// S3Endpoint is the S3 endpoint URL. Required for the s3 backend; HTTPS
	// is required except for loopback (local MinIO) endpoints.
	S3Endpoint string
	// S3Bucket is the bucket of the artifact objects. Required for s3.
	S3Bucket string
	// S3Region is the signing region. Required for s3.
	S3Region string
	// S3AccessKeyID and S3SecretAccessKey are the env-only static
	// credentials. Required for s3; never printed.
	S3AccessKeyID     string
	S3SecretAccessKey string
	// S3SessionToken is an optional env-only temporary credential.
	S3SessionToken string
	// S3ForcePathStyle addresses buckets in the path (MinIO-compatible
	// endpoints).
	S3ForcePathStyle bool
	// S3MultipartThresholdBytes is the size above which a multipart upload
	// is used instead of a single PutObject.
	S3MultipartThresholdBytes int64
	// S3PartSizeBytes is the multipart part size (at least the 5 MiB
	// provider minimum).
	S3PartSizeBytes int64
	// S3Concurrency bounds the parallel multipart part uploads.
	S3Concurrency int
	// MaxRequestBytes bounds a single upload request.
	MaxRequestBytes int64
	// MaxArtifactBytes bounds a single artifact.
	MaxArtifactBytes int64
	// MaxRunBytes bounds the total size of artifacts of one run.
	MaxRunBytes int64
	// MaxProjectBytes bounds the total size of artifacts of one project.
	MaxProjectBytes int64
	// MaxDownloadBytes bounds a single MCP download.
	MaxDownloadBytes int64
	// StagedTTL is the retention of staged, not finalized content.
	StagedTTL time.Duration
}

// LimitsConfig configures the request, event and rate limits.
type LimitsConfig struct {
	// MaxRequestBytes bounds the body of a single request.
	MaxRequestBytes int64
	// MaxEventBytes bounds a single progress event.
	MaxEventBytes int64
	// MaxEventsPerRun bounds the number of progress events of one run.
	MaxEventsPerRun int
	// EventRatePerMinute bounds the progress event rate of one run.
	EventRatePerMinute int
	// RateLimitPerMinute bounds the requests of one agent identity.
	RateLimitPerMinute int
	// RateBurst is the burst size of the rate limiter.
	RateBurst int
}

// LoggingConfig configures structured logging.
type LoggingConfig struct {
	// Level is the minimum log level: debug, info, warn or error.
	Level string
	// Format is "json" or "text".
	Format string
}

// Default returns the default configuration.
func Default() Config {
	return Config{
		HTTP: HTTPConfig{
			Addr:            ":8080",
			ReadTimeout:     30 * time.Second,
			WriteTimeout:    60 * time.Second,
			IdleTimeout:     120 * time.Second,
			ShutdownTimeout: 20 * time.Second,
		},
		Database: DatabaseConfig{
			MaxConns:          20,
			MinConns:          2,
			ConnectTimeout:    10 * time.Second,
			HealthCheckPeriod: 30 * time.Second,
			MaxConnLifetime:   time.Hour,
		},
		Artifacts: ArtifactConfig{
			Backend:                   ArtifactBackendFilesystem,
			RootDir:                   "/var/lib/taskmesh/artifacts",
			S3MultipartThresholdBytes: 16 << 20,
			S3PartSizeBytes:           8 << 20,
			S3Concurrency:             4,
			MaxRequestBytes:           32 << 20,
			MaxArtifactBytes:          16 << 20,
			MaxRunBytes:               64 << 20,
			MaxProjectBytes:           1024 << 20,
			MaxDownloadBytes:          4 << 20,
			StagedTTL:                 24 * time.Hour,
		},
		Limits: LimitsConfig{
			MaxRequestBytes:    1 << 20,
			MaxEventBytes:      64 << 10,
			MaxEventsPerRun:    1000,
			EventRatePerMinute: 120,
			RateLimitPerMinute: 600,
			RateBurst:          60,
		},
		Logging: LoggingConfig{Level: "info", Format: "json"},
	}
}

// Load reads the configuration from the environment and validates it.
//
// Environment variables use the TASKMESH_ prefix.
func Load() (Config, error) {
	return LoadFrom(os.LookupEnv)
}

// LookupFunc reads an environment variable.
type LookupFunc func(string) (string, bool)

// LoadFrom reads the configuration from the given lookup function.
func LoadFrom(lookup LookupFunc) (Config, error) {
	cfg := Default()
	var errs []error

	str := func(name string, target *string) {
		if value, ok := lookup("TASKMESH_" + name); ok {
			*target = value
		}
	}
	dur := func(name string, target *time.Duration) {
		value, ok := lookup("TASKMESH_" + name)
		if !ok {
			return
		}
		parsed, err := time.ParseDuration(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_%s: %w", name, err))
			return
		}
		*target = parsed
	}
	num := func(name string, target *int) {
		value, ok := lookup("TASKMESH_" + name)
		if !ok {
			return
		}
		parsed, err := strconv.Atoi(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_%s: %w", name, err))
			return
		}
		*target = parsed
	}
	num32 := func(name string, target *int32) {
		value, ok := lookup("TASKMESH_" + name)
		if !ok {
			return
		}
		parsed, err := strconv.ParseInt(value, 10, 32)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_%s: %w", name, err))
			return
		}
		*target = int32(parsed)
	}
	num64 := func(name string, target *int64) {
		value, ok := lookup("TASKMESH_" + name)
		if !ok {
			return
		}
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_%s: %w", name, err))
			return
		}
		*target = parsed
	}
	flag := func(name string, target *bool) {
		value, ok := lookup("TASKMESH_" + name)
		if !ok {
			return
		}
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			errs = append(errs, fmt.Errorf("TASKMESH_%s: %w", name, err))
			return
		}
		*target = parsed
	}

	str("HTTP_ADDR", &cfg.HTTP.Addr)
	dur("HTTP_READ_TIMEOUT", &cfg.HTTP.ReadTimeout)
	dur("HTTP_WRITE_TIMEOUT", &cfg.HTTP.WriteTimeout)
	dur("HTTP_IDLE_TIMEOUT", &cfg.HTTP.IdleTimeout)
	dur("HTTP_SHUTDOWN_TIMEOUT", &cfg.HTTP.ShutdownTimeout)
	flag("HTTP_MCP_DISABLE_LOCALHOST_PROTECTION", &cfg.HTTP.MCPDisableLocalhostProtection)

	str("DATABASE_DSN", &cfg.Database.DSN)
	num32("DATABASE_MAX_CONNS", &cfg.Database.MaxConns)
	num32("DATABASE_MIN_CONNS", &cfg.Database.MinConns)
	dur("DATABASE_CONNECT_TIMEOUT", &cfg.Database.ConnectTimeout)
	dur("DATABASE_HEALTH_CHECK_PERIOD", &cfg.Database.HealthCheckPeriod)
	dur("DATABASE_MAX_CONN_LIFETIME", &cfg.Database.MaxConnLifetime)

	str("ARTIFACTS_BACKEND", &cfg.Artifacts.Backend)
	str("ARTIFACTS_ROOT_DIR", &cfg.Artifacts.RootDir)
	str("ARTIFACTS_S3_ENDPOINT", &cfg.Artifacts.S3Endpoint)
	str("ARTIFACTS_S3_BUCKET", &cfg.Artifacts.S3Bucket)
	str("ARTIFACTS_S3_REGION", &cfg.Artifacts.S3Region)
	str("ARTIFACTS_S3_ACCESS_KEY_ID", &cfg.Artifacts.S3AccessKeyID)
	str("ARTIFACTS_S3_SECRET_ACCESS_KEY", &cfg.Artifacts.S3SecretAccessKey)
	str("ARTIFACTS_S3_SESSION_TOKEN", &cfg.Artifacts.S3SessionToken)
	flag("ARTIFACTS_S3_FORCE_PATH_STYLE", &cfg.Artifacts.S3ForcePathStyle)
	num64("ARTIFACTS_S3_MULTIPART_THRESHOLD_BYTES", &cfg.Artifacts.S3MultipartThresholdBytes)
	num64("ARTIFACTS_S3_PART_SIZE_BYTES", &cfg.Artifacts.S3PartSizeBytes)
	num("ARTIFACTS_S3_CONCURRENCY", &cfg.Artifacts.S3Concurrency)
	num64("ARTIFACTS_MAX_REQUEST_BYTES", &cfg.Artifacts.MaxRequestBytes)
	num64("ARTIFACTS_MAX_ARTIFACT_BYTES", &cfg.Artifacts.MaxArtifactBytes)
	num64("ARTIFACTS_MAX_RUN_BYTES", &cfg.Artifacts.MaxRunBytes)
	num64("ARTIFACTS_MAX_PROJECT_BYTES", &cfg.Artifacts.MaxProjectBytes)
	num64("ARTIFACTS_MAX_DOWNLOAD_BYTES", &cfg.Artifacts.MaxDownloadBytes)
	dur("ARTIFACTS_STAGED_TTL", &cfg.Artifacts.StagedTTL)

	num64("LIMITS_MAX_REQUEST_BYTES", &cfg.Limits.MaxRequestBytes)
	num64("LIMITS_MAX_EVENT_BYTES", &cfg.Limits.MaxEventBytes)
	num("LIMITS_MAX_EVENTS_PER_RUN", &cfg.Limits.MaxEventsPerRun)
	num("LIMITS_EVENT_RATE_PER_MINUTE", &cfg.Limits.EventRatePerMinute)
	num("LIMITS_RATE_LIMIT_PER_MINUTE", &cfg.Limits.RateLimitPerMinute)
	num("LIMITS_RATE_BURST", &cfg.Limits.RateBurst)

	str("LOG_LEVEL", &cfg.Logging.Level)
	str("LOG_FORMAT", &cfg.Logging.Format)

	if err := cfg.Validate(); err != nil {
		errs = append(errs, err)
	}
	return cfg, errors.Join(errs...)
}

// Validate checks the configuration for consistency.
func (c Config) Validate() error {
	var errs []error

	if strings.TrimSpace(c.HTTP.Addr) == "" {
		errs = append(errs, errors.New("HTTP_ADDR must not be empty"))
	}
	if strings.TrimSpace(c.Database.DSN) == "" {
		errs = append(errs, errors.New("DATABASE_DSN must not be empty"))
	}
	if c.Database.MaxConns < 1 {
		errs = append(errs, errors.New("DATABASE_MAX_CONNS must be at least 1"))
	}
	if c.Database.MinConns < 0 || c.Database.MinConns > c.Database.MaxConns {
		errs = append(errs, errors.New("DATABASE_MIN_CONNS must be between 0 and DATABASE_MAX_CONNS"))
	}
	backend := strings.ToLower(strings.TrimSpace(c.Artifacts.Backend))
	if backend != ArtifactBackendFilesystem && backend != ArtifactBackendS3 {
		// The value is not a secret, but validation errors never carry
		// credential values either way.
		errs = append(errs, errors.New("ARTIFACTS_BACKEND must be \"filesystem\" or \"s3\""))
	}
	if backend == ArtifactBackendFilesystem {
		if strings.TrimSpace(c.Artifacts.RootDir) == "" {
			errs = append(errs, errors.New("ARTIFACTS_ROOT_DIR must not be empty"))
		}
	}
	if backend == ArtifactBackendS3 {
		errs = append(errs, validateS3Artifacts(c.Artifacts)...)
	}
	if c.Artifacts.MaxArtifactBytes > c.Artifacts.MaxRequestBytes {
		errs = append(errs, errors.New("ARTIFACTS_MAX_ARTIFACT_BYTES must not exceed ARTIFACTS_MAX_REQUEST_BYTES"))
	}
	if c.Artifacts.MaxRunBytes < c.Artifacts.MaxArtifactBytes {
		errs = append(errs, errors.New("ARTIFACTS_MAX_RUN_BYTES must not be smaller than ARTIFACTS_MAX_ARTIFACT_BYTES"))
	}
	if c.Limits.MaxRequestBytes < 1 {
		errs = append(errs, errors.New("LIMITS_MAX_REQUEST_BYTES must be positive"))
	}
	if c.Limits.MaxEventBytes < 1 {
		errs = append(errs, errors.New("LIMITS_MAX_EVENT_BYTES must be positive"))
	}
	if c.Limits.MaxEventsPerRun < 1 {
		errs = append(errs, errors.New("LIMITS_MAX_EVENTS_PER_RUN must be positive"))
	}
	if c.Limits.EventRatePerMinute < 1 {
		errs = append(errs, errors.New("LIMITS_EVENT_RATE_PER_MINUTE must be positive"))
	}
	if c.Limits.RateLimitPerMinute < 1 {
		errs = append(errs, errors.New("LIMITS_RATE_LIMIT_PER_MINUTE must be positive"))
	}
	if c.Limits.RateBurst < 1 {
		errs = append(errs, errors.New("LIMITS_RATE_BURST must be positive"))
	}
	if !validLogLevel(c.Logging.Level) {
		errs = append(errs, fmt.Errorf("LOG_LEVEL %q is not supported", c.Logging.Level))
	}
	if c.Logging.Format != "json" && c.Logging.Format != "text" {
		errs = append(errs, fmt.Errorf("LOG_FORMAT %q is not supported", c.Logging.Format))
	}

	return errors.Join(errs...)
}

// validateS3Artifacts checks the S3 fields required by the s3 backend.
// No credential value is ever included in an error.
func validateS3Artifacts(a ArtifactConfig) []error {
	var errs []error
	required := []struct{ name, value string }{
		{"ARTIFACTS_S3_ENDPOINT", a.S3Endpoint},
		{"ARTIFACTS_S3_BUCKET", a.S3Bucket},
		{"ARTIFACTS_S3_REGION", a.S3Region},
		{"ARTIFACTS_S3_ACCESS_KEY_ID", a.S3AccessKeyID},
		{"ARTIFACTS_S3_SECRET_ACCESS_KEY", a.S3SecretAccessKey},
	}
	for _, item := range required {
		if strings.TrimSpace(item.value) == "" {
			errs = append(errs, fmt.Errorf("%s must not be empty", item.name))
		}
	}
	if endpoint := strings.TrimSpace(a.S3Endpoint); endpoint != "" {
		parsed, err := url.Parse(endpoint)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
			errs = append(errs, errors.New("ARTIFACTS_S3_ENDPOINT must be an http(s) URL with a host"))
		} else if parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname()) {
			// Plain HTTP is only for a local MinIO in a test/dev profile;
			// a remote endpoint must use TLS.
			errs = append(errs, errors.New("ARTIFACTS_S3_ENDPOINT must use https for a non-loopback host"))
		}
	}
	if a.S3MultipartThresholdBytes < 1 {
		errs = append(errs, errors.New("ARTIFACTS_S3_MULTIPART_THRESHOLD_BYTES must be positive"))
	}
	const minPartSize = 5 << 20
	if a.S3PartSizeBytes < minPartSize {
		errs = append(errs, errors.New("ARTIFACTS_S3_PART_SIZE_BYTES must be at least 5 MiB (provider minimum)"))
	} else if a.MaxArtifactBytes > 0 && a.MaxArtifactBytes/a.S3PartSizeBytes > 10000 {
		errs = append(errs, errors.New("ARTIFACTS_S3_PART_SIZE_BYTES is too small for ARTIFACTS_MAX_ARTIFACT_BYTES (more than 10000 parts)"))
	}
	if a.S3Concurrency < 1 || a.S3Concurrency > 32 {
		errs = append(errs, errors.New("ARTIFACTS_S3_CONCURRENCY must be between 1 and 32"))
	}
	return errs
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func validLogLevel(level string) bool {
	switch strings.ToLower(level) {
	case "debug", "info", "warn", "error":
		return true
	default:
		return false
	}
}
