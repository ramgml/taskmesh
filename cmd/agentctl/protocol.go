// protocol.go holds the wire-level error model, request-key generation and
// structured-input loading shared by all agentctl commands.
//
// The error kinds and exit codes follow docs/AGENTCTL_PROPOSAL.md §5. Server
// domain codes are never renamed or translated here.
package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// Exit codes of proposal §5.
const (
	exitOK        = 0
	exitUsage     = 1
	exitConfig    = 2
	exitTransport = 3
	exitProtocol  = 4
	exitDomain    = 5
	exitServer    = 6
	exitFileIO    = 7
)

// Error kinds of proposal §5. fileIO is an additional kind for exit 7 so a
// local artifact/file failure is distinguishable from a usage error in the
// structured envelope.
const (
	kindDomain    = "domain"
	kindConfig    = "config"
	kindUsage     = "usage"
	kindTransport = "transport"
	kindProtocol  = "protocol"
	kindServer    = "server"
	kindFileIO    = "file_io"
)

// cliError is the only error type rendered by the CLI. Exit is derived from
// the classification at construction time and never changed afterwards.
type cliError struct {
	Kind       string
	Code       string
	Message    string
	Details    json.RawMessage // optional server-provided details object
	HTTPStatus int
	RequestKey string // set only for transport errors (proposal §4)
	Exit       int
}

func (e *cliError) Error() string { return e.Code + ": " + e.Message }

func usageError(code, format string, args ...any) *cliError {
	return &cliError{Kind: kindUsage, Code: code, Exit: exitUsage,
		Message: fmt.Sprintf(format, args...)}
}

func configError(code, format string, args ...any) *cliError {
	return &cliError{Kind: kindConfig, Code: code, Exit: exitConfig,
		Message: fmt.Sprintf(format, args...)}
}

func transportError(requestKey, format string, args ...any) *cliError {
	return &cliError{Kind: kindTransport, Code: "transport_error", Exit: exitTransport,
		Message: fmt.Sprintf(format, args...), RequestKey: requestKey}
}

func protocolError(code, format string, args ...any) *cliError {
	return &cliError{Kind: kindProtocol, Code: code, Exit: exitProtocol,
		Message: fmt.Sprintf(format, args...)}
}

func serverError(code, format string, args ...any) *cliError {
	return &cliError{Kind: kindServer, Code: code, Exit: exitServer,
		Message: fmt.Sprintf(format, args...)}
}

func fileIOError(code, format string, args ...any) *cliError {
	return &cliError{Kind: kindFileIO, Code: code, Exit: exitFileIO,
		Message: fmt.Sprintf(format, args...)}
}

func domainError(code, message string, details json.RawMessage, status int) *cliError {
	return &cliError{Kind: kindDomain, Code: code, Message: message,
		Details: details, HTTPStatus: status, Exit: exitDomain}
}

// generateRequestKey returns a UUID-shaped random idempotency key built from
// crypto/rand (proposal §4). It is not a secret.
func generateRequestKey() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10xxxxxx
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// maxRequestKeyBytes mirrors the server limit for X-Request-Key (200 bytes,
// OpenAPI RequestKey parameter).
const maxRequestKeyBytes = 200

// validateRequestKey checks an explicitly supplied request key before it is
// placed into a header.
func validateRequestKey(key string) *cliError {
	if strings.TrimSpace(key) == "" {
		return usageError("invalid_flag", "--request-key must not be empty")
	}
	if len(key) > maxRequestKeyBytes {
		return usageError("invalid_flag",
			"--request-key must not exceed %d bytes", maxRequestKeyBytes)
	}
	if strings.ContainsAny(key, "\r\n") {
		return usageError("invalid_flag", "--request-key must not contain line breaks")
	}
	return nil
}

// splitListFlag flattens a repeatable flag. When comma is true each value is
// additionally split on commas. Duplicates are removed preserving order;
// this is applied only to identifier/enum lists, never to free text.
func splitListFlag(values []string, comma bool) []string {
	seen := make(map[string]bool)
	var out []string
	push := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" || seen[v] {
			return
		}
		seen[v] = true
		out = append(out, v)
	}
	for _, value := range values {
		if comma {
			for _, part := range strings.Split(value, ",") {
				push(part)
			}
			continue
		}
		push(value)
	}
	return out
}

// JSON input files are read from regular files only. Stdin ("-") is not part
// of the MVP (coordinator decision 6), so it is rejected as a usage error
// instead of mixing request input with terminal output.
const maxJSONFileBytes = 8 << 20 // 8 MiB; the server body limit is 4 MiB

// loadJSONFile reads and validates a JSON file of the given shape ("object"
// or "array"). A missing/unreadable/non-regular file is a local file I/O
// error (exit 7); malformed JSON or a wrong top-level shape is a usage
// error (exit 1).
func loadJSONFile(path, flagName, shape string) (json.RawMessage, *cliError) {
	if path == "-" {
		return nil, usageError("invalid_flag",
			"%s: stdin (\"-\") is not supported in the MVP; use a regular file", flagName)
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fileIOError("file_read_error", "%s: cannot read %s: %v", flagName, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fileIOError("file_read_error", "%s: %s is not a regular file", flagName, path)
	}
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, fileIOError("file_read_error", "%s: cannot read %s: %v", flagName, path, err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxJSONFileBytes+1))
	if err != nil {
		return nil, fileIOError("file_read_error", "%s: cannot read %s: %v", flagName, path, err)
	}
	if int64(len(data)) > maxJSONFileBytes {
		return nil, usageError("invalid_flag", "%s: file %s exceeds %d bytes",
			flagName, path, int64(maxJSONFileBytes))
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, usageError("invalid_flag", "%s: file %s is empty", flagName, path)
	}
	if shape == "object" && !strings.HasPrefix(trimmed, "{") {
		return nil, usageError("invalid_flag", "%s: file %s must contain a JSON object", flagName, path)
	}
	if shape == "array" && !strings.HasPrefix(trimmed, "[") {
		return nil, usageError("invalid_flag", "%s: file %s must contain a JSON array", flagName, path)
	}
	if !json.Valid([]byte(trimmed)) {
		return nil, usageError("invalid_flag", "%s: file %s contains invalid JSON", flagName, path)
	}
	return json.RawMessage(trimmed), nil
}

// loadJSONObjectMap loads a JSON object file and returns its members for
// merging (used by tasks complete --result-file).
func loadJSONObjectMap(path, flagName string) (map[string]json.RawMessage, *cliError) {
	raw, err := loadJSONFile(path, flagName, "object")
	if err != nil {
		return nil, err
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(raw, &members); err != nil {
		return nil, usageError("invalid_flag", "%s: file %s must contain a JSON object", flagName, path)
	}
	return members, nil
}
