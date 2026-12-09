package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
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
	Check(ctx context.Context, consumerID string, version int64,
		filterKey string) (snapshots.Version, error)
	Page(ctx context.Context, consumerID string, version int64, filterKey string,
		after *snapshots.Position, limit int) ([]snapshots.Item, *snapshots.Position, error)
}

// SnapshotEnricher resolves the canonical event metadata of one snapshot row.
type SnapshotEnricher interface {
	Metadata(ctx context.Context, row obspostgres.SnapshotRow,
		versionCreatedAt time.Time) (*obspostgres.SnapshotMetadata, error)
}

// SnapshotEnricherFactory creates a per-request enricher.
type SnapshotEnricherFactory interface {
	NewSnapshotEnricher() *obspostgres.SnapshotEnricher
}

// DeliveryStore is the delivery read model and ack transaction surface.
type DeliveryStore interface {
	ListDeliveries(ctx context.Context, consumerID string, allowlist []uuid.UUID,
		after *int64, limit int) ([]obspostgres.DeliveryRead, bool, error)
	LatestTaskEvent(ctx context.Context, taskID uuid.UUID, status string) (*obspostgres.EventRead, error)
	Ack(ctx context.Context, consumerID string, allowlist []uuid.UUID,
		deliveryID, requestKey, fingerprint string) (obspostgres.AckResult, error)
}

// PublicOptions configures the public listener handler.
type PublicOptions struct {
	// Auth is required for every protected endpoint.
	Auth Authenticator
	// Snapshots materializes and pages snapshots of GET /tasks.
	Snapshots SnapshotStore
	// Deliveries serves GET /deliveries and POST /deliveries/{id}/ack.
	Deliveries DeliveryStore
	// SnapshotEvents resolves the canonical event metadata of snapshot rows.
	SnapshotEvents SnapshotEnricherFactory
	// RateLimiter bounds requests per consumer. Nil disables the limit.
	RateLimiter *ratelimit.Limiter
	// BodyLimit bounds the request body in bytes. Non-positive means the
	// default.
	BodyLimit int64
	// Logger receives redacted operation logs. Nil disables logging.
	Logger *slog.Logger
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
	mux.HandleFunc("/", h.notFound)
	return h.limitBody(mux)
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

// authenticated resolves the bearer token, applies the per-consumer rate
// limit and calls the endpoint.
func (h *handler) authenticated(endpoint func(http.ResponseWriter, *http.Request, auth.Consumer)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
		internalError(w)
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

// allowRequest applies the per-consumer token bucket.
func (h *handler) allowRequest(w http.ResponseWriter, consumerID string) bool {
	if h.opts.RateLimiter == nil {
		return true
	}
	allowed, wait := h.opts.RateLimiter.Allow(consumerID)
	if allowed {
		return true
	}
	seconds := int(wait.Seconds())
	if seconds < 1 {
		seconds = 1
	}
	w.Header().Set("Retry-After", formatSeconds(seconds))
	writeError(w, codeRateLimited, "the request rate limit is exceeded",
		map[string]any{"retry_after_seconds": seconds})
	return false
}

func formatSeconds(seconds int) string {
	if seconds <= 0 {
		seconds = 1
	}
	return strconv.Itoa(seconds)
}
