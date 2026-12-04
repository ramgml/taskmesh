// Package app contains the application lifecycle: health endpoints, graceful
// shutdown and the wiring of the server components.
package app

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"
)

// Pinger reports whether a dependency is available.
type Pinger interface {
	// Ping verifies that the dependency is reachable.
	Ping(ctx context.Context) error
}

// HealthHandler serves the liveness and readiness endpoints.
//
// Liveness never depends on the database: a failing readiness must not
// trigger a restart loop of a healthy process.
type HealthHandler struct {
	// DB is the database used by the readiness check. When nil the
	// readiness endpoint reports the service as ready.
	DB Pinger
	// Timeout bounds the readiness check.
	Timeout time.Duration
	// Version is reported by the liveness endpoint.
	Version string

	ready atomic.Bool
}

// NewHealthHandler creates a health handler for the given database.
func NewHealthHandler(db Pinger, timeout time.Duration, version string) *HealthHandler {
	handler := &HealthHandler{DB: db, Timeout: timeout, Version: version}
	handler.ready.Store(true)
	return handler
}

// SetReady marks the service as ready or not ready.
func (h *HealthHandler) SetReady(ready bool) { h.ready.Store(ready) }

// Liveness answers GET /healthz.
func (h *HealthHandler) Liveness(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"version": h.Version,
	})
}

// Readiness answers GET /readyz.
func (h *HealthHandler) Readiness(w http.ResponseWriter, r *http.Request) {
	if !h.ready.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "not_ready",
			"reason": "starting",
		})
		return
	}

	if h.DB != nil {
		ctx := r.Context()
		if h.Timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, h.Timeout)
			defer cancel()
		}
		if err := h.DB.Ping(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status": "not_ready",
				"reason": "database_unavailable",
			})
			return
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ready",
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
