package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
)

// DefaultBodyLimit is the default request body limit (API-008).
const DefaultBodyLimit int64 = 64 * 1024

// MaximumBodyLimit is the hard upper bound of the configurable body limit.
const MaximumBodyLimit int64 = 256 * 1024

// Authenticator resolves a bearer token to a consumer (OBS-017).
type Authenticator interface {
	Authenticate(ctx context.Context, rawToken string) (auth.Consumer, error)
}

// SnapshotStore is the versioned snapshot materializer surface.
type SnapshotStore interface {
	Create(ctx context.Context, consumerID string, filter snapshots.Filter) (snapshots.Version, error)
	Page(ctx context.Context, consumerID string, version int64, filterKey string,
		after *snapshots.Position, limit int) ([]snapshots.Item, *snapshots.Position, error)
}

// DeliveryStore is the delivery read model and ack transaction surface.
type DeliveryStore interface {
	ListDeliveries(ctx context.Context, consumerID string, allowlist []uuid.UUID,
		after *int64, limit int) ([]obspostgres.DeliveryRead, bool, error)
	Ack(ctx context.Context, consumerID string, allowlist []uuid.UUID,
		deliveryID, requestKey, fingerprint string) (obspostgres.AckResult, error)
}

// Metrics records bounded observer counters. Nil disables recording.
type Metrics interface {
	// RecordAPIError counts one consumer API error response by code.
	RecordAPIError(code string)
	// RecordClaimConflict counts one already_claimed response.
	RecordClaimConflict()
}

// PublicOptions configures the public listener handler.
type PublicOptions struct {
	// Auth is required for every protected endpoint.
	Auth Authenticator
	// Snapshots materializes and pages snapshots of GET /tasks.
	Snapshots SnapshotStore
	// Deliveries serves GET /deliveries and POST /deliveries/{id}/ack.
	Deliveries DeliveryStore
	// Dispatches serves the dispatch claim lifecycle (OBS-IMP-007).
	Dispatches DispatchAPI
	// RateLimiter bounds requests per consumer. Nil disables the limit.
	RateLimiter *ratelimit.Limiter
	// IPRateLimiter bounds requests per remote address before
	// authentication. Nil disables the limit.
	IPRateLimiter *ratelimit.Limiter
	// BodyLimit bounds the request body in bytes. Non-positive means the
	// default.
	BodyLimit int64
	// Logger receives redacted operation logs. Nil disables logging.
	Logger *slog.Logger
	// Metrics records error and conflict counters. Nil disables recording.
	Metrics Metrics
}

// metricsWriter exposes the error hook of writeError without a global
// variable, so every error response increments observer_api_errors_total.
type metricsWriter struct {
	http.ResponseWriter
	metrics Metrics
}

func (w *metricsWriter) recordAPIError(code string) {
	if w.metrics != nil {
		w.metrics.RecordAPIError(code)
	}
}

func (w *metricsWriter) recordClaimConflict() {
	if w.metrics != nil {
		w.metrics.RecordClaimConflict()
	}
}

type handler struct {
	opts      PublicOptions
	bodyLimit int64
}

// NewPublicHandler builds the public listener handler: the unauthenticated
// liveness probe and the authenticated consumer API v1.
func NewPublicHandler(opts PublicOptions) http.Handler {
	bodyLimit := opts.BodyLimit
	if bodyLimit <= 0 {
		bodyLimit = DefaultBodyLimit
	}
	h := &handler{opts: opts, bodyLimit: bodyLimit}

	mux := http.NewServeMux()
	mux.HandleFunc(HealthPath, h.health)
	mux.HandleFunc(TasksPath, h.authenticated(h.tasks))
	mux.HandleFunc(DeliveriesPath, h.authenticated(h.deliveries))
	mux.HandleFunc(DeliveriesPath+"/{id}/ack", h.authenticated(h.ack))
	mux.HandleFunc(DispatchesClaimPath, h.authenticated(h.claim))
	mux.HandleFunc(DispatchesPath, h.authenticated(h.dispatches))
	mux.HandleFunc(DispatchesPath+"/{id}/heartbeat", h.authenticated(h.heartbeat))
	mux.HandleFunc(DispatchesPath+"/{id}/release", h.authenticated(h.release))
	mux.HandleFunc(DispatchesPath+"/{id}/complete", h.authenticated(h.complete))
	mux.HandleFunc("/", h.notFound)
	base := h.limitBody(mux)
	if opts.Metrics == nil {
		return base
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base.ServeHTTP(&metricsWriter{ResponseWriter: w, metrics: opts.Metrics}, r)
	})
}

func (h *handler) notFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, codeNotFound, "the requested path does not exist", nil)
}

func (h *handler) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.notFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// limitBody caps the request body before the handler reads it.
func (h *handler) limitBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > h.bodyLimit {
			invalidRequest(w, "the request body is too large", nil)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, h.bodyLimit)
		next.ServeHTTP(w, r)
	})
}

// authenticated applies the per-IP limit before authentication, then resolves
// the bearer token and applies the per-consumer limit.
func (h *handler) authenticated(endpoint func(http.ResponseWriter, *http.Request, auth.Consumer)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !h.allowIP(w, r) {
			return
		}
		consumer, ok := h.authenticate(w, r)
		if !ok {
			return
		}
		if !h.allowRequest(w, consumer.ID) {
			return
		}
		endpoint(w, r, consumer)
	}
}

// authenticate maps the Authorization header to a consumer. A missing or
// invalid token is 401; a disabled or revoked consumer is 403.
func (h *handler) authenticate(w http.ResponseWriter, r *http.Request) (auth.Consumer, bool) {
	if h.opts.Auth == nil {
		writeError(w, codeUnauthorized, "a valid bearer token is required", nil)
		return auth.Consumer{}, false
	}
	rawToken, err := auth.ParseBearerToken(r.Header.Get("Authorization"))
	if err != nil {
		writeError(w, codeUnauthorized, "a valid bearer token is required", nil)
		return auth.Consumer{}, false
	}
	consumer, err := h.opts.Auth.Authenticate(r.Context(), rawToken)
	if err != nil {
		switch {
		case errors.Is(err, auth.ErrRevoked):
			writeError(w, codeForbidden, "the consumer is disabled or revoked", nil)
		case errors.Is(err, auth.ErrInvalidToken):
			writeError(w, codeUnauthorized, "the bearer token is invalid", nil)
		default:
			internalError(w)
		}
		return auth.Consumer{}, false
	}
	return consumer, true
}

// allowIP applies the pre-authentication token bucket of the remote address.
// X-Forwarded-For is deliberately ignored: it is client-controlled.
func (h *handler) allowIP(w http.ResponseWriter, r *http.Request) bool {
	if h.opts.IPRateLimiter == nil {
		return true
	}
	allowed, wait := h.opts.IPRateLimiter.Allow(remoteIP(r.RemoteAddr))
	if allowed {
		return true
	}
	writeRateLimited(w, wait)
	return false
}

// allowRequest applies the per-consumer token bucket.
func (h *handler) allowRequest(w http.ResponseWriter, consumerID string) bool {
	if h.opts.RateLimiter == nil {
		return true
	}
	allowed, wait := h.opts.RateLimiter.Allow(consumerID)
	if allowed {
		return true
	}
	writeRateLimited(w, wait)
	return false
}

func writeRateLimited(w http.ResponseWriter, wait time.Duration) {
	seconds := int(wait.Seconds())
	if seconds < 1 {
		seconds = 1
	}
	w.Header().Set("Retry-After", formatSeconds(seconds))
	writeError(w, codeRateLimited, "the request rate limit is exceeded",
		map[string]any{"retry_after_seconds": seconds})
}

// remoteIP extracts the host of RemoteAddr without trusting proxy headers.
func remoteIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err != nil {
		host = strings.TrimSpace(remoteAddr)
	}
	if host == "" {
		return "unknown"
	}
	return host
}

func formatSeconds(seconds int) string {
	if seconds <= 0 {
		seconds = 1
	}
	return strconv.Itoa(seconds)
}
