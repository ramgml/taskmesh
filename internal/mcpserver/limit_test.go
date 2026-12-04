package mcpserver_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/mcpserver"
)

// newLimitHandler builds the MCP handler with the given body limit. The
// authentication store is deliberately empty: the body limit is applied by
// the transport before an identity is resolved.
func newLimitHandler(maxRequestBytes int64) http.Handler {
	return mcpserver.Handler(mcpserver.Dependencies{
		Auth: &auth.Authenticator{},
		Limits: mcpserver.Limits{
			MaxRequestBytes: maxRequestBytes,
		},
	})
}

func TestHandlerRejectsAnOversizedBody(t *testing.T) {
	handler := newLimitHandler(64)

	request := httptest.NewRequest(http.MethodPost, "/mcp",
		strings.NewReader(strings.Repeat("x", 128)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code == http.StatusOK {
		t.Fatalf("the oversized request must be rejected: %s", response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "exceeds") {
		t.Fatalf("the error must name the body limit: %s", response.Body.String())
	}
}

func TestHandlerAcceptsABodyWithinTheLimit(t *testing.T) {
	handler := newLimitHandler(4096)

	request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{`+
			`"protocolVersion":"2025-06-18","capabilities":{},`+
			`"clientInfo":{"name":"test","version":"1.0.0"}}}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), "exceeds") {
		t.Fatalf("the body limit rejected a request within the limit: %s", response.Body.String())
	}
}
