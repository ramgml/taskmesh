// Package httpapi provides the HTTP handlers of taskmesh-observer.
//
// The public listener serves the unauthenticated liveness probe and the
// consumer metadata API v1 (OBS-IMP-006). Every other path requires a bearer
// token; the consumer_id is derived from the token only. The administrative
// listener serves the readiness probe and is never exposed publicly.
package httpapi

import (
	"context"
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
	// MetricsPath is the Prometheus endpoint of the administrative listener.
	MetricsPath = "/metrics"
	// TasksPath is the versioned task snapshot endpoint.
	TasksPath = "/v1/observer/tasks"
	// DeliveriesPath is the delivery list endpoint.
	DeliveriesPath = "/v1/observer/deliveries"
	// DispatchesPath is the dispatch claim lookup and lifecycle base path.
	DispatchesPath = "/v1/observer/dispatches"
	// DispatchesClaimPath is the dispatch claim endpoint.
	DispatchesClaimPath = DispatchesPath + "/claim"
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

// NewReadyHandler builds the administrative readiness handler.
func NewReadyHandler(readiness Readiness) http.Handler {
	return NewAdminHandler(readiness, nil)
}

// NewAdminHandler builds the administrative handler: readiness and the
// optional Prometheus metrics endpoint. Both live only on the loopback admin
// listener and are never mounted on the public listener (RET-003, RET-004).
func NewAdminHandler(readiness Readiness, metricsHandler http.Handler) http.Handler {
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
	if metricsHandler != nil {
		mux.Handle("GET "+MetricsPath, metricsHandler)
	}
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
