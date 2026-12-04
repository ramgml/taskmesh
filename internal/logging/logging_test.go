package logging_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/logging"
)

func TestLoggerRedactsSecrets(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.NewLogger("info", "json", &buf)

	logger.Info("call",
		slog.String("token", "super-secret"),
		slog.String("authorization", "Bearer abc"),
		slog.String("task_id", "task-1"),
	)

	out := buf.String()
	if strings.Contains(out, "super-secret") {
		t.Fatalf("token leaked into logs: %s", out)
	}
	if strings.Contains(out, "Bearer abc") {
		t.Fatalf("authorization leaked into logs: %s", out)
	}
	if !strings.Contains(out, "task-1") {
		t.Fatalf("non-secret field was dropped: %s", out)
	}
	if !strings.Contains(out, logging.Redacted) {
		t.Fatalf("expected redaction placeholder in %s", out)
	}
}

func TestLoggerRedactsNestedGroup(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.NewLogger("info", "json", &buf)

	logger.Info("call", slog.Group("auth",
		slog.String("password", "hunter2"),
		slog.String("agent", "a1"),
	))

	out := buf.String()
	if strings.Contains(out, "hunter2") {
		t.Fatalf("nested password leaked: %s", out)
	}
	if !strings.Contains(out, "a1") {
		t.Fatalf("nested non-secret field was dropped: %s", out)
	}
}

func TestLoggerHonoursLevel(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.NewLogger("warn", "json", &buf)

	logger.Debug("debug message")
	logger.Info("info message")
	logger.Warn("warn message")

	out := buf.String()
	if strings.Contains(out, "debug message") || strings.Contains(out, "info message") {
		t.Fatalf("records below the level must be dropped: %s", out)
	}
	if !strings.Contains(out, "warn message") {
		t.Fatalf("warn record missing: %s", out)
	}
}

func TestJSONFormatIsValidJSON(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.NewLogger("info", "json", &buf)
	logger.Info("hello", slog.String("k", "v"))

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("log line is not valid JSON: %v (%s)", err, buf.String())
	}
	if record["msg"] != "hello" {
		t.Fatalf("record = %v", record)
	}
}

func TestLoggerWithoutWriterDoesNotPanic(t *testing.T) {
	logger := logging.Logger(logging.Config{Level: "info", Format: "json"})

	if logger == nil {
		t.Fatal("the logger must be created")
	}
	logger.Info("the logger must accept a record")
}
