// Package httpapi provides the HTTP handlers of taskmesh-observer.
//
// The foundation serves the public liveness probe and the administrative
// readiness probe. The metadata API endpoints belong to later observer tasks;
// an unknown path is answered with 404.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
)

const (
	// HealthPath is the unauthenticated liveness probe.
	HealthPath = "/v1/observer/healthz"
	// ReadyPath is the readiness probe of the administrative listener.
	ReadyPath = "/readyz"
)

// Readiness configures the readiness probe.
type Readiness struct {
	// Pool is the observer runtime pool.
	Pool *pgxpool.Pool
	// TaskMeshSchema is the schema holding the observer views.
	TaskMeshSchema string
	// CheckVersion validates the observer schema version. When nil the
	// embedded migration check is used.
	CheckVersion func(context.Context) error
	// Timeout bounds the whole readiness check.
	Timeout time.Duration
}

// NewPublicHandler builds the public listener handler.
//
// The liveness probe never touches the database: readiness is a separate
// administrative check (API-011).
func NewPublicHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+HealthPath, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

// NewReadyHandler builds the administrative readiness handler.
func NewReadyHandler(readiness Readiness) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+ReadyPath, func(w http.ResponseWriter, r *http.Request) {
		reason, ok := readiness.check(r.Context())
		if !ok {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"status": "not_ready",
				"code":   reason,
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	return mux
}

// check runs all readiness conditions and returns the machine readable reason
// of the first failure. The response never includes the DSN or a SQL error.
func (r Readiness) check(parent context.Context) (string, bool) {
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	if r.Pool == nil {
		return "database_unreachable", false
	}
	if err := r.Pool.Ping(ctx); err != nil {
		return "database_unreachable", false
	}

	checkVersion := r.CheckVersion
	if checkVersion == nil {
		checkVersion = func(ctx context.Context) error {
			return observerMigrate.CheckVersion(ctx, r.Pool)
		}
	}
	if err := checkVersion(ctx); err != nil {
		return "schema_version_mismatch", false
	}

	schema := pgx.Identifier{r.TaskMeshSchema}.Sanitize()
	if err := probe(ctx, r.Pool,
		"SELECT 1 FROM "+schema+".observer_task_metadata LIMIT 1"); err != nil {
		return "taskmesh_views_unavailable", false
	}
	if err := probe(ctx, r.Pool,
		"SELECT 1 FROM observer.observer_consumers LIMIT 1"); err != nil {
		return "observer_schema_unavailable", false
	}
	return "", true
}

// probe verifies that a relation exists and is readable. An empty relation is
// readable: no rows is not a readiness failure. Only a missing relation or an
// insufficient privilege is.
func probe(ctx context.Context, pool *pgxpool.Pool, query string) error {
	var one int
	err := pool.QueryRow(ctx, query).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	return err
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	// Marshal instead of Encoder: the responses are compared byte for byte
	// by the deployment probes, so no trailing newline is emitted.
	payload, err := json.Marshal(body)
	if err != nil {
		http.Error(w, `{"code":"internal_error","message":"encode the response"}`,
			http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}
