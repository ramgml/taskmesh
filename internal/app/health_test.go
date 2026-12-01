package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/app"
)

type fakePinger struct{ err error }

func (f fakePinger) Ping(context.Context) error { return f.err }

func decode(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode body %q: %v", rec.Body.String(), err)
	}
	return payload
}

func TestLivenessDoesNotDependOnDatabase(t *testing.T) {
	handler := app.NewHealthHandler(fakePinger{err: errors.New("db down")}, time.Second, "v0.1.0")

	rec := httptest.NewRecorder()
	handler.Liveness(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	payload := decode(t, rec)
	if payload["status"] != "ok" {
		t.Fatalf("payload = %v", payload)
	}
}

func TestReadinessReflectsDatabase(t *testing.T) {
	handler := app.NewHealthHandler(fakePinger{err: errors.New("db down")}, time.Second, "v0.1.0")

	rec := httptest.NewRecorder()
	handler.Readiness(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
	payload := decode(t, rec)
	if payload["reason"] != "database_unavailable" {
		t.Fatalf("payload = %v", payload)
	}
}

func TestReadinessReportsNotReadyBeforeStart(t *testing.T) {
	handler := app.NewHealthHandler(fakePinger{}, time.Second, "v0.1.0")
	handler.SetReady(false)

	rec := httptest.NewRecorder()
	handler.Readiness(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestReadinessOKWithHealthyDatabase(t *testing.T) {
	handler := app.NewHealthHandler(fakePinger{}, time.Second, "v0.1.0")

	rec := httptest.NewRecorder()
	handler.Readiness(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestBodyLimitMiddleware(t *testing.T) {
	handler := app.BodyLimitMiddleware(4)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 64)
		n, _ := r.Body.Read(buf)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf[:n])
	}))

	req := httptest.NewRequest(http.MethodPost, "/", stringsReader("0123456789"))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Body.Len() > 4 {
		t.Fatalf("body was not limited: %q", rec.Body.String())
	}
}

func TestRequestIDMiddleware(t *testing.T) {
	handler := app.RequestIDMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(app.RequestIDFromContext(r.Context())))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Body.Len() == 0 {
		t.Fatal("request id was not propagated")
	}
	if rec.Header().Get("X-Request-Id") == "" {
		t.Fatal("request id header was not set")
	}
}

func stringsReader(s string) *strings.Reader { return strings.NewReader(s) }
