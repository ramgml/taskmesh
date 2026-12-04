// Package logging provides structured logging with redaction of secrets.
package logging

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
)

// Redacted is the placeholder written instead of a secret value.
const Redacted = "[redacted]"

// secretKeys are the field names whose values MUST NOT be written to logs.
var secretKeys = map[string]bool{
	"token":         true,
	"bearer":        true,
	"authorization": true,
	"password":      true,
	"secret":        true,
	"dsn":           true,
	"database_dsn":  true,
	"api_key":       true,
	"private_key":   true,
	"credential":    true,
}

// Logger builds the application logger.
func Logger(cfg Config) *slog.Logger {
	// A handler without a writer panics on the first record, so the
	// standard output is used when the caller does not set one.
	if cfg.Writer == nil {
		cfg.Writer = os.Stdout
	}
	opts := &slog.HandlerOptions{Level: parseLevel(cfg.Level)}
	var handler slog.Handler
	switch strings.ToLower(cfg.Format) {
	case "text":
		handler = slog.NewTextHandler(cfg.Writer, opts)
	default:
		handler = slog.NewJSONHandler(cfg.Writer, opts)
	}
	return slog.New(newRedactingHandler(handler))
}

// Config configures the logger.
type Config struct {
	// Level is the minimum level: debug, info, warn or error.
	Level string
	// Format is "json" or "text".
	Format string
	// Writer receives the log records. Defaults to os.Stdout.
	Writer io.Writer
}

// NewLogger builds a logger writing to the given writer.
func NewLogger(level, format string, writer io.Writer) *slog.Logger {
	if writer == nil {
		writer = os.Stdout
	}
	return Logger(Config{Level: level, Format: format, Writer: writer})
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// redactingHandler removes secret values from log records.
type redactingHandler struct {
	inner slog.Handler
}

func newRedactingHandler(inner slog.Handler) slog.Handler {
	return &redactingHandler{inner: inner}
}

func (h *redactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *redactingHandler) Handle(ctx context.Context, record slog.Record) error {
	redacted := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		redacted.AddAttrs(redactAttr(attr))
		return true
	})
	return h.inner.Handle(ctx, redacted)
}

func (h *redactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted := make([]slog.Attr, 0, len(attrs))
	for _, attr := range attrs {
		redacted = append(redacted, redactAttr(attr))
	}
	return &redactingHandler{inner: h.inner.WithAttrs(redacted)}
}

func (h *redactingHandler) WithGroup(name string) slog.Handler {
	return &redactingHandler{inner: h.inner.WithGroup(name)}
}

func redactAttr(attr slog.Attr) slog.Attr {
	if secretKeys[strings.ToLower(attr.Key)] {
		return slog.String(attr.Key, Redacted)
	}
	if attr.Value.Kind() == slog.KindGroup {
		group := attr.Value.Group()
		out := make([]any, 0, len(group))
		for _, item := range group {
			out = append(out, redactAttr(item))
		}
		return slog.Group(attr.Key, out...)
	}
	return attr
}
