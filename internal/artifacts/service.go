// Package artifacts implements the artifact storage of TaskMesh.
//
// The content of an artifact is written to a local volume once, staged and
// then finalized. The metadata of the artifact lives in PostgreSQL and the
// content is immutable: a finalized artifact can never change
// (SPEC §25 ART-001–005).
//
// The content is copied into a temporary file outside of the artifact
// storage while it is hashed, and only then published. The idempotency
// reservation, the ownership checks and the metadata mutation share one
// transaction and one pool connection: the file I/O runs while that
// transaction is open, but it never takes a second connection from the pool
// (SPEC §19 IDEM-002, §25 ART-002).
package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/artifactstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/runstore"
)

// Limits of the artifact storage.
const (
	// MaxRequestBytes is the default largest artifact of a single REST
	// upload. It matches the default transport limit of an upload request.
	MaxRequestBytes int64 = 32 * 1024 * 1024
	// MaxRunBytes is the total size of the artifacts of a run.
	MaxRunBytes int64 = 512 * 1024 * 1024
	// MaxProjectBytes is the total size of the artifacts of a project.
	MaxProjectBytes int64 = 4 * 1024 * 1024 * 1024
	// MaxSmallArtifactBytes is the largest artifact of the MCP profile.
	MaxSmallArtifactBytes int64 = 256 * 1024
)

// MaxRequestKeyBytes bounds the request key of an artifact upload.
//
// The bound is the number of bytes of the normalized key as it is stored in
// idempotency_records.request_key, so a key on the boundary is accepted and
// one byte more is rejected. It is the single source of the limit: the
// transports use this constant as well, so an early transport check and the
// service check never accept different keys.
const MaxRequestKeyBytes = 200

// normalizeRequestKey applies the one rule of the service: a request key is
// stored and looked up without leading and trailing whitespace.
func normalizeRequestKey(key domain.RequestKey) domain.RequestKey {
	return domain.RequestKey(strings.TrimSpace(string(key)))
}

// Limits are the limits of the artifact service.
//
// MaxArtifactBytes is the single maximum of an artifact for every
// transport. MaxSmallArtifactBytes is the separate limit of the MCP profile:
// the base64 content of a small artifact has to fit into the body limit of
// the MCP transport.
type Limits struct {
	// MaxArtifactBytes bounds the content of a single artifact.
	MaxArtifactBytes int64
	// MaxSmallArtifactBytes bounds the content of a single MCP artifact.
	MaxSmallArtifactBytes int64
}

// DefaultLimits returns the default artifact limits.
func DefaultLimits() Limits {
	return Limits{
		MaxArtifactBytes:      MaxRequestBytes,
		MaxSmallArtifactBytes: MaxSmallArtifactBytes,
	}
}

// Normalize replaces the unset values with the defaults and keeps the small
// artifact limit within the artifact limit.
func (l Limits) Normalize() Limits {
	def := DefaultLimits()
	if l.MaxArtifactBytes <= 0 {
		l.MaxArtifactBytes = def.MaxArtifactBytes
	}
	if l.MaxSmallArtifactBytes <= 0 {
		l.MaxSmallArtifactBytes = def.MaxSmallArtifactBytes
	}
	if l.MaxSmallArtifactBytes > l.MaxArtifactBytes {
		l.MaxSmallArtifactBytes = l.MaxArtifactBytes
	}
	return l
}

// Option configures the artifact service.
type Option func(*Service)

// WithLimits sets the limits of the artifact service.
func WithLimits(limits Limits) Option {
	return func(service *Service) {
		service.limits = limits.Normalize()
	}
}

// Storage backends recorded in artifacts.storage_backend.
const (
	// BackendFilesystem is the local-directory backend.
	BackendFilesystem = "filesystem"
	// BackendS3 is the S3-compatible backend.
	BackendS3 = "s3"
)

// WithStorage registers an additional backend storage.
//
// The storage passed to NewService is the primary backend used for new
// artifacts. During a migration rows of both backends exist, and reads and
// removals are routed by the storage_backend column of the row; this option
// registers the other backend for that mixed period.
func WithStorage(backend string, storage Storage) Option {
	return func(service *Service) {
		if service.storages == nil {
			service.storages = map[string]Storage{}
		}
		service.storages[backend] = storage
	}
}

// Storage is the content storage of the artifacts.
type Storage interface {
	// Put writes the content of an artifact and returns its path.
	Put(ctx context.Context, key string, content io.Reader) (string, int64, error)
	// Open returns a reader of the content of an artifact.
	Open(ctx context.Context, path string) (io.ReadCloser, error)
	// Remove deletes the content of an artifact.
	Remove(ctx context.Context, path string) error
}

// LocalStorage stores the artifacts in a local directory.
type LocalStorage struct {
	root string
}

// NewLocalStorage creates a local artifact storage.
func NewLocalStorage(root string) (*LocalStorage, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("artifacts: the storage root must not be empty")
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, fmt.Errorf("artifacts: create storage root: %w", err)
	}
	return &LocalStorage{root: root}, nil
}

// Backend returns the backend name recorded for this storage.
func (s *LocalStorage) Backend() string { return BackendFilesystem }

// Root returns the storage root directory.
func (s *LocalStorage) Root() string { return s.root }

// Put writes the content of an artifact.
func (s *LocalStorage) Put(ctx context.Context, key string, content io.Reader) (string, int64, error) {
	path := filepath.Join(s.root, key)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return "", 0, fmt.Errorf("artifacts: create directory: %w", err)
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".upload-*")
	if err != nil {
		return "", 0, fmt.Errorf("artifacts: create temporary file: %w", err)
	}
	written, err := io.Copy(file, content)
	if err != nil {
		_ = file.Close()
		_ = os.Remove(file.Name())
		return "", 0, fmt.Errorf("artifacts: write content: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(file.Name())
		return "", 0, fmt.Errorf("artifacts: close content: %w", err)
	}
	if err := os.Rename(file.Name(), path); err != nil {
		_ = os.Remove(file.Name())
		return "", 0, fmt.Errorf("artifacts: publish content: %w", err)
	}
	return path, written, nil
}

// Open returns a reader of the content of an artifact.
func (s *LocalStorage) Open(ctx context.Context, path string) (io.ReadCloser, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("artifacts: open content: %w", err)
	}
	return file, nil
}

// Remove deletes the content of an artifact.
//
// The directory of the artifact is removed as well when it becomes empty, so
// a rejected upload leaves no trace in the storage.
func (s *LocalStorage) Remove(ctx context.Context, path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("artifacts: remove content: %w", err)
	}
	if directory := filepath.Dir(path); directory != s.root {
		if err := os.Remove(directory); err != nil && !errors.Is(err, os.ErrNotExist) {
			// A non empty directory keeps the other artifacts of the run.
			var pathError *os.PathError
			if !errors.As(err, &pathError) {
				return fmt.Errorf("artifacts: remove directory: %w", err)
			}
		}
	}
	return nil
}

// fingerprintPayload is the stable part of an upload request.
//
// The content itself is not part of the fingerprint: the checksum of the
// stored content identifies it.
type fingerprintPayload struct {
	// Name is the name of the artifact inside the run.
	Name string `json:"name"`
	// MediaType is the content type of the artifact.
	MediaType string `json:"media_type"`
	// Size is the size of the content.
	Size int64 `json:"size"`
	// SHA256 is the checksum of the content.
	SHA256 string `json:"sha256"`
}

// Service is the artifact service.
type Service struct {
	pool      *pgxpool.Pool
	artifacts *artifactstore.Repository
	runs      *runstore.Repository
	events    *eventstore.Repository
	idem      *postgres.Store
	storage   Storage
	storages  map[string]Storage
	limits    Limits
}

// NewService creates an artifact service.
func NewService(pool *pgxpool.Pool, storage Storage, options ...Option) *Service {
	service := &Service{
		pool:      pool,
		artifacts: artifactstore.NewRepository(pool),
		runs:      runstore.NewRepository(pool),
		events:    eventstore.NewRepository(pool),
		idem:      postgres.NewStore(pool),
		storage:   storage,
		storages:  map[string]Storage{backendNameOf(storage): storage},
		limits:    DefaultLimits(),
	}
	for _, option := range options {
		option(service)
	}
	return service
}

// Transport identifies the transport that carries an artifact upload.
//
// The transport selects the endpoint identity of the request fingerprint:
// the normalized REST route for REST and the tool name for MCP (SPEC §19
// IDEM-001).
type Transport string

// Transports of the artifact upload.
const (
	// TransportREST is the HTTP API of TaskMesh.
	TransportREST Transport = "rest"
	// TransportMCP is the MCP server of TaskMesh.
	TransportMCP Transport = "mcp"
)

// RESTRoute of the artifact upload used by the request fingerprint.
const RESTRoute = "POST /v1/runs/{id}/artifacts"

// MCPTool of the artifact upload used by the request fingerprint.
const MCPTool = "artifact_put"

// CreateRequest describes a new artifact.
type CreateRequest struct {
	// RunID is the owner of the artifact.
	RunID domain.RunID
	// FencingToken is the token of the run.
	FencingToken domain.FencingToken
	// Name is the name of the artifact inside the run.
	Name string
	// MediaType is the content type of the artifact.
	MediaType string
	// Content is the content of the artifact.
	Content io.Reader
	// RequestKey makes the command idempotent. It is required: a retry
	// with the same key and fingerprint replays the stored artifact
	// instead of creating a second one (SPEC §19 IDEM-001).
	RequestKey domain.RequestKey
	// Small restricts the artifact to the size limit of the MCP profile.
	Small bool
	// Transport is the transport of the upload. The empty value means
	// TransportREST.
	Transport Transport
	// Tool is the MCP tool name of the upload. It is used as the endpoint
	// identity of the fingerprint when the transport is MCP; the empty
	// value means MCPTool.
	Tool string
}

// endpoint returns the endpoint identity of the request fingerprint.
func (r CreateRequest) endpoint() string {
	if r.Transport == TransportMCP {
		if tool := strings.TrimSpace(r.Tool); tool != "" {
			return tool
		}
		return MCPTool
	}
	return RESTRoute
}

// Create stores the content of an artifact and stages its metadata.
//
// The order of the steps follows SPEC §19 IDEM-002: the accept and authorize
// step, then the canonical fingerprint, then the reservation of the request
// key, and only a request without a stored record runs the ordinary
// ownership, fencing and quota checks and performs exactly one domain
// mutation. A replay never writes a second artifact file and never fails on
// a run that became terminal or was taken over after the first response.
//
// The content is staged outside of the artifact storage while it is hashed:
// the fingerprint needs the checksum, but a replay must not publish a file.
//
// The request key is normalized (leading and trailing whitespace is removed)
// before anything else, and this value is used by the reservation, the stored
// response and the replay authorization alike.
func (s *Service) Create(ctx context.Context, principal *auth.Principal,
	req CreateRequest) (domain.Artifact, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return domain.Artifact{}, err
	}
	// The key is normalized once and this very value is used by the
	// fingerprint lookup, the reservation, the stored response and the
	// replay authorization.
	key := normalizeRequestKey(req.RequestKey)
	if key == "" {
		return domain.Artifact{}, domain.NewError(domain.CodeInvalidRequest,
			"the request key is required for an artifact upload")
	}
	// The key is bounded in bytes: every transport stores the same value in
	// idempotency_records.request_key, so the limit belongs to the service
	// and not to a single transport.
	if len(key) > MaxRequestKeyBytes {
		return domain.Artifact{}, domain.NewError(domain.CodeInvalidRequest,
			"the request key must not exceed %d bytes", MaxRequestKeyBytes).
			WithDetail("limit", MaxRequestKeyBytes)
	}
	if strings.TrimSpace(req.Name) == "" {
		return domain.Artifact{}, domain.NewError(domain.CodeInvalidRequest,
			"the artifact name must not be empty")
	}
	// The transport selects the endpoint identity of the fingerprint: an
	// unknown value must not silently become REST.
	switch req.Transport {
	case "", TransportREST, TransportMCP:
	default:
		return domain.Artifact{}, domain.NewError(domain.CodeInvalidRequest,
			"unknown artifact transport %q", req.Transport).
			WithDetail("transport", string(req.Transport))
	}

	limit := s.limits.MaxArtifactBytes
	if req.Small {
		limit = s.limits.MaxSmallArtifactBytes
	}

	staged, err := stageContent(req.Content, limit)
	if err != nil {
		return domain.Artifact{}, err
	}
	defer func() { _ = staged.Remove() }()

	fingerprint, err := domain.NewRequestFingerprint(postgres.OpArtifactCreate,
		req.endpoint(),
		domain.FingerprintTarget{RunID: req.RunID}, fingerprintPayload{
			Name:      req.Name,
			MediaType: mediaType(req.MediaType),
			Size:      staged.size,
			SHA256:    staged.sha256,
		})
	if err != nil {
		return domain.Artifact{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("artifacts: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// The reservation serializes concurrent requests with the same key. A
	// stored record is resolved before the active/fencing/quota checks: the
	// replay must work after the run became terminal or was taken over.
	record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
		postgres.OpArtifactCreate, key, fingerprint,
		domain.FingerprintTarget{RunID: req.RunID})
	if err != nil {
		return domain.Artifact{}, err
	}
	if record != nil {
		if !record.Completed {
			// Unreachable with the current reservation: the reservation
			// inserts the row inside the mutation transaction and the
			// conflict blocks until that transaction commits, so a
			// concurrent retry either sees a completed record or waits.
			// The branch stays as a guard; a retry that met an unfinished
			// record would be a defect, and answering idempotency_conflict
			// would contradict IDEM-003, which requires a concurrent retry
			// to receive the stored response of the same mutation.
			return domain.Artifact{}, domain.NewError(domain.CodeIdempotencyConflict,
				"request key %q is already in progress", key)
		}
		// The replay reads the current row in the same transaction: a pool
		// read here would need a second connection while the transaction of
		// the replay holds one.
		return s.replayedArtifact(ctx, tx, record)
	}

	run, err := s.runs.GetTx(ctx, tx, req.RunID)
	if err != nil {
		return domain.Artifact{}, err
	}
	if run.AgentID != principal.AgentID {
		return domain.Artifact{}, domain.NewError(domain.CodeForbidden,
			"the run belongs to another agent")
	}
	if run.Status != domain.RunStatusActive {
		return domain.Artifact{}, domain.NewError(domain.CodeInvalidState,
			"the run is %s and cannot own a new artifact", run.Status).
			WithDetail("run_status", string(run.Status))
	}
	if req.FencingToken != 0 && run.FencingToken != req.FencingToken {
		return domain.Artifact{}, domain.NewError(domain.CodeStaleFencingToken,
			"the fencing token does not match").
			WithDetail("expected_fencing_token", int64(run.FencingToken))
	}

	// The run, the project and the quotas are read inside the reservation
	// transaction: a second pool connection taken while the transaction is
	// open would let MaxConns concurrent uploads deadlock on the pool. The
	// same rule holds for the replay path of an existing key, which reads
	// the current row in this transaction. The content is written while
	// this transaction is open, so a request with the same key waits on the
	// unique index of the reservation; it waits with its own single
	// connection and never needs a second one.
	projectID, err := s.checkQuota(ctx, tx, run, staged.size)
	if err != nil {
		return domain.Artifact{}, err
	}

	// The content is published only for a request that owns the mutation:
	// a replay stopped above and never reaches this point.
	content, err := staged.Reader()
	if err != nil {
		return domain.Artifact{}, err
	}
	artifactID := domain.NewArtifactID()
	path, size, err := s.storage.Put(ctx, storageKey(run.ID, artifactID), content)
	if err != nil {
		return domain.Artifact{}, err
	}
	if size != staged.size {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, domain.NewError(domain.CodeArtifactChecksum,
			"the stored size does not match the staged content").
			WithDetail("expected_size", staged.size).
			WithDetail("reported_size", size)
	}

	artifact := domain.Artifact{
		ID:        artifactID,
		RunID:     run.ID,
		ProjectID: projectID,
		Name:      req.Name,
		MediaType: mediaType(req.MediaType),
		Size:      size,
		SHA256:    staged.sha256,
		State:     domain.ArtifactStateStaged,
	}

	stored, err := s.insert(ctx, tx, artifact, path)
	if err != nil {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &run.TaskID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    "artifact.staged",
		Data: map[string]any{
			"artifact_id": string(stored.ID),
			"name":        stored.Name,
			"size":        stored.Size,
			"sha256":      stored.SHA256,
		},
	}); err != nil {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, err
	}

	if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpArtifactCreate,
		key, 201, stored); err != nil {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		// The outcome of the commit is ambiguous: it may have reached the
		// server even though the reply was lost. Removing the content
		// would then leave a replay with metadata but without a file, so
		// the content is kept; an upload that really rolled back leaves an
		// unreferenced file behind, which is harmless for correctness.
		return domain.Artifact{}, fmt.Errorf("artifacts: commit: %w", err)
	}
	return stored, nil
}

// replayedArtifact returns the response of an already reserved request key.
//
// The stored response is the artifact of the original upload. The public
// one-shot upload finalizes it afterwards, so the replay reads the current
// record: the same artifact with the finalized state and the same JSON that
// the first request returned (SPEC §19 IDEM-001, IDEM-002).
//
// The current row is read in the transaction of the caller: the replay runs
// while the reservation transaction is open, and a pool read would take a
// second connection and deadlock the pool under MaxConns concurrent retries.
func (s *Service) replayedArtifact(ctx context.Context, tx pgx.Tx,
	record *postgres.Record) (domain.Artifact, error) {

	var stored domain.Artifact
	if err := json.Unmarshal(record.Response, &stored); err != nil {
		return domain.Artifact{}, fmt.Errorf("artifacts: decode replayed artifact: %w", err)
	}
	current, err := artifactByIDTx(ctx, tx, stored.ID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return stored, nil
		}
		return domain.Artifact{}, err
	}
	return current, nil
}

// stagedContent is the content of an upload before it becomes visible.
//
// The content is copied into a temporary file outside of the artifact
// storage while its checksum is computed. The file is removed when the
// request is a replay or fails, so a repeated upload leaves no second file.
type stagedContent struct {
	file   *os.File
	size   int64
	sha256 string
}

// stageContent copies the content into a temporary file and hashes it.
//
// The copy stops one byte past the limit: an oversized upload is rejected
// without keeping the whole body. The reported detail "size" is therefore
// exactly limit+1 — the smallest size that exceeds the limit, not the real
// size of the upload. Reading the real size would mean reading the whole
// body, which is what the limit protects against.
//
// The temporary file lives in os.TempDir() (TMPDIR), not in the artifact
// root, and it is written before the run is authorized and before the request
// key is reserved. This order follows SPEC §19 IDEM-002, which puts the replay
// ahead of the ownership, fencing and state checks, and it is the documented
// compromise: any agent with the tasks_execute scope can name a foreign or a
// missing run and make the server write up to the artifact limit into TMPDIR.
// The file is removed on every refusal: stageContent removes it on its own
// error paths and Create removes it with a deferred call as soon as staging
// succeeded.
//
// The maintenance command only walks the artifact root, so a file left behind
// by an abrupt process exit between the staging and the deferred removal has
// no collector. Deployments must therefore keep TMPDIR on a disk with a size
// quota instead of tmpfs, so the leftovers of a crash stay bounded and are
// reclaimed by the node's own temporary-file policy.
func stageContent(content io.Reader, limit int64) (*stagedContent, error) {
	file, err := os.CreateTemp("", "taskmesh-artifact-*")
	if err != nil {
		return nil, fmt.Errorf("artifacts: stage content: %w", err)
	}
	staged := &stagedContent{file: file}

	digest := sha256.New()
	size, err := io.Copy(io.MultiWriter(file, digest), io.LimitReader(content, limit+1))
	if err != nil {
		_ = staged.Remove()
		return nil, fmt.Errorf("artifacts: stage content: %w", err)
	}
	if size > limit {
		_ = staged.Remove()
		return nil, domain.NewError(domain.CodeArtifactTooLarge,
			"the artifact exceeds the limit of %d bytes", limit).
			WithDetail("size", size).
			WithDetail("limit", limit)
	}
	staged.size = size
	staged.sha256 = hex.EncodeToString(digest.Sum(nil))
	return staged, nil
}

// Reader rewinds the staged content for the storage write.
func (c *stagedContent) Reader() (io.Reader, error) {
	if _, err := c.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("artifacts: rewind staged content: %w", err)
	}
	return c.file, nil
}

// Remove deletes the staged content.
func (c *stagedContent) Remove() error {
	name := c.file.Name()
	_ = c.file.Close()
	if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// FinalizeRequest describes the finalization of an artifact.
type FinalizeRequest struct {
	// ArtifactID is the finalized artifact.
	ArtifactID domain.ArtifactID
	// SHA256 is the checksum expected by the client.
	SHA256 string
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Finalize publishes a staged artifact.
//
// The checksum of the content is verified, and the run of the artifact must
// still be the current run of the task: an artifact of a taken over run can
// never be published (SPEC §25 ART-003).
//
// A finalized artifact is immutable: finalizing it again returns the
// published artifact instead of an error. The replay of a lost upload
// response reaches this point after the one-shot operation already
// finalized the artifact, including after the run became terminal or was
// taken over, so the state of the run is not re-checked (SPEC §19 IDEM-002).
//
// The replay stays authorized as the original upload (SPEC §25 ART-003): the
// artifact must belong to the project of the caller, and the caller must
// either pass the request key of the upload that created it or own the
// current run of the artifact.
func (s *Service) Finalize(ctx context.Context, principal *auth.Principal,
	req FinalizeRequest) (domain.Artifact, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return domain.Artifact{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("artifacts: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	artifact, err := artifactByIDTx(ctx, tx, req.ArtifactID)
	if err != nil {
		return domain.Artifact{}, err
	}

	if artifact.State == domain.ArtifactStateFinalized {
		// The replay must not become a way to read another principal's
		// metadata: the project and the author of the artifact are checked
		// before the stored checksum is even compared.
		if err := s.authorizeFinalizedReplay(ctx, tx, principal, artifact,
			req.RequestKey); err != nil {
			return domain.Artifact{}, err
		}
		if err := verifyChecksum(artifact, req.SHA256); err != nil {
			return domain.Artifact{}, err
		}
		return artifact, nil
	}

	run, err := s.runs.GetTx(ctx, tx, artifact.RunID)
	if err != nil {
		return domain.Artifact{}, err
	}
	if run.AgentID != principal.AgentID {
		return domain.Artifact{}, domain.NewError(domain.CodeForbidden,
			"the run belongs to another agent")
	}
	if run.Status != domain.RunStatusActive {
		return domain.Artifact{}, domain.NewError(domain.CodeInvalidState,
			"the run is %s and cannot finalize an artifact", run.Status).
			WithDetail("run_status", string(run.Status))
	}

	if err := verifyChecksum(artifact, req.SHA256); err != nil {
		return domain.Artifact{}, err
	}

	var state string
	err = tx.QueryRow(ctx,
		`UPDATE artifacts SET state = 'finalized'
		 WHERE id = $1 AND state = 'staged'
		 RETURNING state`, artifact.ID).Scan(&state)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// A concurrent request finalized the artifact between the read
			// above and this update. The artifact is published already, so
			// the retry returns it instead of a race error.
			if current, readErr := artifactByIDTx(ctx, tx, artifact.ID); readErr == nil &&
				current.State == domain.ArtifactStateFinalized {
				if err := s.authorizeFinalizedReplay(ctx, tx, principal, current,
					req.RequestKey); err != nil {
					return domain.Artifact{}, err
				}
				if err := verifyChecksum(current, req.SHA256); err != nil {
					return domain.Artifact{}, err
				}
				return current, nil
			}
			return domain.Artifact{}, domain.NewError(domain.CodeInvalidState,
				"the artifact is already finalized")
		}
		return domain.Artifact{}, fmt.Errorf("artifacts: finalize: %w", err)
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &run.TaskID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    "artifact.finalized",
		Data: map[string]any{
			"artifact_id": string(artifact.ID),
			"sha256":      artifact.SHA256,
			"size":        artifact.Size,
		},
	}); err != nil {
		return domain.Artifact{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Artifact{}, fmt.Errorf("artifacts: commit: %w", err)
	}

	artifact.State = domain.ArtifactStateFinalized
	return artifact, nil
}

// Get returns the metadata and the content of an artifact.
func (s *Service) Get(ctx context.Context, principal *auth.Principal,
	artifactID domain.ArtifactID) (domain.Artifact, io.ReadCloser, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return domain.Artifact{}, nil, err
	}
	artifact, err := s.artifacts.ByID(ctx, artifactID)
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	if artifact.ProjectID != principal.ProjectID {
		return domain.Artifact{}, nil, domain.ErrProjectForbidden
	}
	if artifact.State != domain.ArtifactStateFinalized {
		return domain.Artifact{}, nil, domain.NewError(domain.CodeArtifactNotFinalized,
			"the artifact is not finalized")
	}

	backend, ref, err := s.storageRefOf(ctx, artifactID)
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	storage, err := s.storageForBackend(backend)
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	content, err := storage.Open(ctx, ref)
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	return artifact, content, nil
}

// checkQuota verifies the limits of the run and of the project and returns
// the project of the run.
//
// Every read runs inside the transaction of the mutation: a service must not
// take a second pool connection while it holds a transaction, otherwise
// MaxConns concurrent uploads can deadlock on the pool.
func (s *Service) checkQuota(ctx context.Context, tx pgx.Tx, run domain.Run,
	size int64) (domain.ProjectID, error) {

	var runBytes int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(sum(size), 0) FROM artifacts WHERE run_id = $1`,
		run.ID).Scan(&runBytes); err != nil {
		return "", fmt.Errorf("artifacts: read run usage: %w", err)
	}
	if runBytes+size > MaxRunBytes {
		return "", domain.NewError(domain.CodeArtifactTooLarge,
			"the run exceeds the artifact limit of %d bytes", MaxRunBytes).
			WithDetail("limit", MaxRunBytes)
	}

	projectID, err := projectOfTx(ctx, tx, run.TaskID)
	if err != nil {
		return "", err
	}
	var projectBytes int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(sum(size), 0) FROM artifacts WHERE project_id = $1`,
		projectID).Scan(&projectBytes); err != nil {
		return "", fmt.Errorf("artifacts: read project usage: %w", err)
	}
	if projectBytes+size > MaxProjectBytes {
		return "", domain.NewError(domain.CodeArtifactTooLarge,
			"the project exceeds the artifact limit of %d bytes", MaxProjectBytes).
			WithDetail("limit", MaxProjectBytes)
	}
	return projectID, nil
}

// insert stores the metadata of a staged artifact.
func (s *Service) insert(ctx context.Context, tx pgx.Tx, artifact domain.Artifact,
	path string) (domain.Artifact, error) {

	var stored domain.Artifact
	err := tx.QueryRow(ctx,
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size,
		    sha256, state, storage_path, storage_backend)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		 RETURNING id, run_id, project_id, name, media_type, size, sha256, state, created_at`,
		artifact.ID, artifact.RunID, artifact.ProjectID, artifact.Name,
		artifact.MediaType, artifact.Size, artifact.SHA256, artifact.State, path,
		backendNameOf(s.storage)).
		Scan(&stored.ID, &stored.RunID, &stored.ProjectID, &stored.Name,
			&stored.MediaType, &stored.Size, &stored.SHA256, &stored.State,
			&stored.CreatedAt)
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("artifacts: insert artifact: %w", err)
	}
	return stored, nil
}

// storageRefOf returns the backend and the opaque storage reference of an
// artifact: a filesystem path or an S3 object key, selected by the row.
func (s *Service) storageRefOf(ctx context.Context, artifactID domain.ArtifactID) (string, string, error) {
	var ref *string
	var backend string
	if err := s.pool.QueryRow(ctx,
		`SELECT storage_path, storage_backend FROM artifacts WHERE id = $1`, artifactID).
		Scan(&ref, &backend); err != nil {
		return "", "", fmt.Errorf("artifacts: read storage reference: %w", err)
	}
	if ref == nil {
		return "", "", domain.NewError(domain.CodeNotFound,
			"the artifact has no stored content")
	}
	return backend, *ref, nil
}

// storageForBackend returns the storage registered for a backend.
func (s *Service) storageForBackend(backend string) (Storage, error) {
	if storage, ok := s.storages[backend]; ok {
		return storage, nil
	}
	return nil, fmt.Errorf("artifacts: no storage is registered for backend %q", backend)
}

// backendNameOf returns the backend name of a storage, defaulting to the
// filesystem backend for storages that do not name themselves.
func backendNameOf(storage Storage) string {
	if named, ok := storage.(interface{ Backend() string }); ok {
		if name := named.Backend(); name != "" {
			return name
		}
	}
	return BackendFilesystem
}

// projectOfTx returns the project of a task inside the given transaction.
func projectOfTx(ctx context.Context, tx pgx.Tx, taskID domain.TaskID) (domain.ProjectID, error) {
	var projectID domain.ProjectID
	if err := tx.QueryRow(ctx, `SELECT project_id FROM tasks WHERE id = $1`,
		taskID).Scan(&projectID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", domain.ErrNotFound
		}
		return "", fmt.Errorf("artifacts: read project: %w", err)
	}
	return projectID, nil
}

// artifactByIDTx returns the metadata of an artifact inside the given
// transaction.
//
// A service must never read through the pool while it holds a transaction:
// the pool could be exhausted by the waiting transactions and the read would
// deadlock with them.
func artifactByIDTx(ctx context.Context, tx pgx.Tx, id domain.ArtifactID) (domain.Artifact, error) {
	var artifact domain.Artifact
	err := tx.QueryRow(ctx,
		`SELECT id, run_id, project_id, name, media_type, size, sha256, state, created_at
		 FROM artifacts WHERE id = $1`, id).
		Scan(&artifact.ID, &artifact.RunID, &artifact.ProjectID, &artifact.Name,
			&artifact.MediaType, &artifact.Size, &artifact.SHA256, &artifact.State,
			&artifact.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Artifact{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("artifacts: read artifact: %w", err)
	}
	return artifact, nil
}

// authorizeFinalizedReplay authorizes the replay of a finalized artifact.
//
// A finalized artifact is still the metadata of another principal's run, so
// the replay repeats the authorization of the original upload instead of
// trusting the artifact identifier alone (SPEC §25 ART-003):
//
//   - the artifact must belong to the project of the caller;
//   - the caller must own the upload that created the artifact. When the
//     caller passes the request key of the upload, the completed
//     idempotency record of that key must hold this very artifact: this is
//     the retry path and it keeps working after the run became terminal or
//     was taken over (SPEC §19 IDEM-002);
//   - without a request key the caller must own the current run of the
//     artifact, the same ownership that finalizing a staged artifact
//     requires.
func (s *Service) authorizeFinalizedReplay(ctx context.Context, tx pgx.Tx,
	principal *auth.Principal, artifact domain.Artifact,
	requestKey domain.RequestKey) error {

	if artifact.ProjectID != principal.ProjectID {
		return domain.ErrProjectForbidden
	}
	if key := normalizeRequestKey(requestKey); key != "" {
		owned, err := artifactCreatedWithKey(ctx, tx, principal.AgentID,
			key, artifact.ID)
		if err != nil {
			return err
		}
		if !owned {
			return domain.NewError(domain.CodeForbidden,
				"the artifact belongs to another agent")
		}
		return nil
	}

	run, err := s.runs.GetTx(ctx, tx, artifact.RunID)
	if err != nil {
		return err
	}
	if run.AgentID != principal.AgentID {
		return domain.NewError(domain.CodeForbidden,
			"the artifact belongs to another agent")
	}
	return nil
}

// artifactCreatedWithKey reports whether the request key of the agent
// produced this very artifact.
//
// The stored response of an artifact upload is the artifact of the original
// request, so the record identifies both the author and the result of the
// upload without a separate author column.
func artifactCreatedWithKey(ctx context.Context, tx pgx.Tx, agentID domain.AgentID,
	key domain.RequestKey, artifactID domain.ArtifactID) (bool, error) {

	var response []byte
	err := tx.QueryRow(ctx,
		`SELECT response FROM idempotency_records
		 WHERE agent_id = $1 AND operation = $2 AND request_key = $3
		   AND response IS NOT NULL`,
		agentID, postgres.OpArtifactCreate, key).Scan(&response)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("artifacts: read the idempotency record: %w", err)
	}

	var stored domain.Artifact
	if err := json.Unmarshal(response, &stored); err != nil {
		return false, fmt.Errorf("artifacts: decode the idempotency record: %w", err)
	}
	return stored.ID == artifactID, nil
}

// storageKey builds the storage key of an artifact.
func storageKey(runID domain.RunID, artifactID domain.ArtifactID) string {
	return filepath.Join(string(runID), string(artifactID))
}

// verifyChecksum rejects a client checksum that does not match the content.
func verifyChecksum(artifact domain.Artifact, requested string) error {
	if requested == "" || requested == artifact.SHA256 {
		return nil
	}
	return domain.NewError(domain.CodeArtifactChecksum,
		"the checksum does not match the stored content").
		WithDetail("expected_sha256", artifact.SHA256).
		WithDetail("reported_sha256", requested)
}

// mediaType returns the content type of an artifact.
func mediaType(value string) string {
	if strings.TrimSpace(value) == "" {
		return "application/octet-stream"
	}
	return value
}

// Metadata returns the metadata of an artifact without its content.
func (s *Service) Metadata(ctx context.Context, principal *auth.Principal,
	artifactID domain.ArtifactID) (domain.Artifact, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return domain.Artifact{}, err
	}
	artifact, err := s.artifacts.ByID(ctx, artifactID)
	if err != nil {
		return domain.Artifact{}, err
	}
	if artifact.ProjectID != principal.ProjectID {
		return domain.Artifact{}, domain.ErrProjectForbidden
	}
	return artifact, nil
}
