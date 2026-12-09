package httpapi

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestHealthzDoesNotRequireDatabase verifies the liveness probe with no pool
// at all: it answers 200 and the minimal body of API-011.
func TestHealthzDoesNotRequireDatabase(t *testing.T) {
	server := httptest.NewServer(NewPublicHandler())
	defer server.Close()

	response, err := http.Get(server.URL + HealthPath)
	if err != nil {
		t.Fatalf("GET %s: %v", HealthPath, err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.StatusCode)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the body: %v", err)
	}
	if strings.TrimSpace(string(body)) != `{"status":"ok"}` {
		t.Fatalf("body = %q", body)
	}
}

// TestPublicHandlerHasNoOtherEndpoints verifies that the foundation exposes no
// metadata endpoints and no readiness on the public listener.
func TestPublicHandlerHasNoOtherEndpoints(t *testing.T) {
	server := httptest.NewServer(NewPublicHandler())
	defer server.Close()

	for _, path := range []string{"/v1/observer/tasks", ReadyPath} {
		response, err := http.Get(server.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", path, response.StatusCode)
		}
	}
}

// TestReadyWithoutPool verifies the readiness policy fails closed when the
// database is not reachable.
func TestReadyWithoutPool(t *testing.T) {
	server := httptest.NewServer(NewReadyHandler(Readiness{TaskMeshSchema: "public"}))
	defer server.Close()

	response, err := http.Get(server.URL + ReadyPath)
	if err != nil {
		t.Fatalf("GET %s: %v", ReadyPath, err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", response.StatusCode)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the body: %v", err)
	}
	if !strings.Contains(string(body), `"code":"database_unreachable"`) {
		t.Fatalf("body = %q", body)
	}
}
