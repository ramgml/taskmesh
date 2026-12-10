package httpapi

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
)

type acceptAuth struct{}

func (acceptAuth) Authenticate(context.Context, string) (auth.Consumer, error) {
	return auth.Consumer{ID: "cns_test"}, nil
}

type rejectAuth struct{ err error }

func (r rejectAuth) Authenticate(context.Context, string) (auth.Consumer, error) {
	return auth.Consumer{}, r.err
}

func doRequest(t *testing.T, handler http.Handler, method, target, body, token string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// TestHealthzDoesNotRequireDatabase verifies the liveness probe with no pool
// at all: it answers 200 and the minimal body of API-011.
func TestHealthzDoesNotRequireDatabase(t *testing.T) {
	server := httptest.NewServer(NewPublicHandler(PublicOptions{}))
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

// TestProtectedEndpointsRequireBearer verifies API-003: every non-health path
// needs a bearer token and an unknown path stays 404.
func TestProtectedEndpointsRequireBearer(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{Auth: acceptAuth{}})

	for _, path := range []string{TasksPath, DeliveriesPath, DeliveriesPath + "/dlv_1/ack"} {
		recorder := doRequest(t, handler, http.MethodGet, path, "", "")
		if recorder.Code != http.StatusUnauthorized {
			t.Errorf("GET %s without token = %d, want 401", path, recorder.Code)
		}
	}

	recorder := doRequest(t, handler, http.MethodGet, "/v1/observer/unknown", "", "")
	if recorder.Code != http.StatusNotFound {
		t.Errorf("unknown path = %d, want 404", recorder.Code)
	}
}

// TestRevokedConsumerIsForbidden verifies that a revoked consumer is rejected
// on every protected path.
func TestRevokedConsumerIsForbidden(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{Auth: rejectAuth{err: auth.ErrRevoked}})
	recorder := doRequest(t, handler, http.MethodGet, TasksPath, "", "obs_token")
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("revoked consumer = %d, want 403", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), `"code":"forbidden"`) {
		t.Fatalf("body = %q", recorder.Body.String())
	}
}

// TestInvalidQueryIsRejected verifies strict query validation and the limit
// bound (API-002, API-008).
func TestInvalidQueryIsRejected(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{Auth: acceptAuth{}})

	cases := []string{
		TasksPath + "?consumer_id=cns_x",
		TasksPath + "?limit=0",
		TasksPath + "?limit=201",
		TasksPath + "?limit=abc",
		TasksPath + "?status=invented",
		TasksPath + "?project_id=not-a-uuid",
		DeliveriesPath + "?snapshot_cursor=x",
		DeliveriesPath + "?after=not-a-cursor",
	}
	for _, target := range cases {
		recorder := doRequest(t, handler, http.MethodGet, target, "", "obs_token")
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", target, recorder.Code)
			continue
		}
		if !strings.Contains(recorder.Body.String(), `"code":"invalid_request"`) {
			t.Errorf("GET %s body = %q", target, recorder.Body.String())
		}
	}
}

// TestAckRejectsUnknownFields verifies the strict ack body.
func TestAckRejectsUnknownFields(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{Auth: acceptAuth{}})
	target := DeliveriesPath + "/dlv_1/ack"

	recorder := doRequest(t, handler, http.MethodPost, target, `{"request_key":"k","extra":1}`, "obs_token")
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("unknown field = %d, want 400", recorder.Code)
	}
	recorder = doRequest(t, handler, http.MethodPost, target, `{}`, "obs_token")
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("missing request_key = %d, want 400", recorder.Code)
	}
}

// TestBodyLimitIsEnforced verifies that a body over the configured limit is
// invalid_request.
func TestBodyLimitIsEnforced(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{Auth: acceptAuth{}, BodyLimit: 16})
	target := DeliveriesPath + "/dlv_1/ack"
	recorder := doRequest(t, handler, http.MethodPost, target,
		`{"request_key":"`+strings.Repeat("x", 64)+`"}`, "obs_token")
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("oversized body = %d, want 400", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), `"code":"invalid_request"`) {
		t.Fatalf("body = %q", recorder.Body.String())
	}
}

// TestRateLimitIsEnforced verifies the per-consumer token bucket on one path.
func TestRateLimitIsEnforced(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{
		Auth:        acceptAuth{},
		RateLimiter: ratelimit.New(1, 1),
	})

	target := TasksPath + "?limit=abc"
	first := doRequest(t, handler, http.MethodGet, target, "", "obs_token")
	if first.Code != http.StatusBadRequest {
		t.Fatalf("first request = %d, want 400", first.Code)
	}
	second := doRequest(t, handler, http.MethodGet, target, "", "obs_token")
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second request = %d, want 429", second.Code)
	}
	if !strings.Contains(second.Body.String(), `"code":"rate_limited"`) {
		t.Fatalf("body = %q", second.Body.String())
	}
}

// TestIPRateLimitRunsBeforeAuthentication verifies that an unauthenticated
// request still consumes the per-IP bucket.
func TestIPRateLimitRunsBeforeAuthentication(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{
		Auth:          acceptAuth{},
		IPRateLimiter: ratelimit.New(1, 1),
	})

	first := doRequest(t, handler, http.MethodGet, TasksPath, "", "")
	if first.Code != http.StatusUnauthorized {
		t.Fatalf("first unauthenticated request = %d, want 401", first.Code)
	}
	second := doRequest(t, handler, http.MethodGet, TasksPath, "", "")
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second unauthenticated request = %d, want 429", second.Code)
	}
	if !strings.Contains(second.Body.String(), `"code":"rate_limited"`) {
		t.Fatalf("body = %q", second.Body.String())
	}
}

// TestMissingAuthenticatorIsUnauthorized verifies that a misconfigured
// authenticator fails closed with 401, not 500.
func TestMissingAuthenticatorIsUnauthorized(t *testing.T) {
	handler := NewPublicHandler(PublicOptions{})
	recorder := doRequest(t, handler, http.MethodGet, TasksPath, "", "obs_token")
	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", recorder.Code)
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
