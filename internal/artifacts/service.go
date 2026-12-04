// Package artifacts implements the artifact storage of TaskMesh.
//
// The content of an artifact is written to a local volume once, staged and
// then finalized. The metadata of the artifact lives in PostgreSQL and the
// content is immutable: a finalized artifact can never change
// (SPEC §25 ART-001–005).
//
// The file operations never run inside a transaction that holds the task
// row: the content is written first, the metadata is written afterwards.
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
		limits:    DefaultLimits(),
	}
	for _, option := range options {
		option(service)
	}
	return service
}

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
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
	// Small restricts the artifact to the size limit of the MCP profile.
	Small bool
}

// Create stores the content of an artifact and stages its metadata.
//
// The content is written to the storage before the metadata is written, so
// a failed upload never leaves a visible artifact behind.
func (s *Service) Create(ctx context.Context, principal *auth.Principal,
	req CreateRequest) (domain.Artifact, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return domain.Artifact{}, err
	}
	if strings.TrimSpace(req.Name) == "" {
		return domain.Artifact{}, domain.NewError(domain.CodeInvalidRequest,
			"the artifact name must not be empty")
	}

	limit := s.limits.MaxArtifactBytes
	if req.Small {
		limit = s.limits.MaxSmallArtifactBytes
	}

	run, err := s.runs.Get(ctx, req.RunID)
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

	// The content is written outside of the transaction: the file
	// operations must not hold the lock of the task row.
	artifactID := domain.NewArtifactID()
	key := storageKey(run.ID, artifactID)
	path, size, err := s.storage.Put(ctx, key, req.Content)
	if err != nil {
		return domain.Artifact{}, err
	}
	if size > limit {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, domain.NewError(domain.CodeArtifactTooLarge,
			"the artifact exceeds the limit of %d bytes", limit).
			WithDetail("size", size).
			WithDetail("limit", limit)
	}

	checksum, err := checksumOf(path)
	if err != nil {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, err
	}

	if err := s.checkQuota(ctx, run, size, limit); err != nil {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, fmt.Errorf("artifacts: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// The request key makes the upload idempotent: a replay of the same
	// request returns the stored artifact instead of a second one.
	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpArtifactCreate,
			"POST /v1/runs/{id}/artifacts",
			domain.FingerprintTarget{RunID: req.RunID}, fingerprintPayload{
				Name:      req.Name,
				MediaType: mediaType(req.MediaType),
				Size:      size,
				SHA256:    checksum,
			})
		if err != nil {
			_ = s.storage.Remove(ctx, path)
			return domain.Artifact{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpArtifactCreate, req.RequestKey, fingerprint,
			domain.FingerprintTarget{RunID: req.RunID})
		if err != nil {
			_ = s.storage.Remove(ctx, path)
			return domain.Artifact{}, err
		}
		if record != nil {
			_ = s.storage.Remove(ctx, path)
			if !record.Completed {
				return domain.Artifact{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed domain.Artifact
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return domain.Artifact{}, fmt.Errorf("artifacts: decode replayed artifact: %w", err)
			}
			return replayed, nil
		}
	}

	artifact := domain.Artifact{
		ID:        artifactID,
		RunID:     run.ID,
		ProjectID: projectOf(ctx, s.pool, run.TaskID),
		Name:      req.Name,
		MediaType: mediaType(req.MediaType),
		Size:      size,
		SHA256:    checksum,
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

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpArtifactCreate,
			req.RequestKey, 201, stored); err != nil {
			_ = s.storage.Remove(ctx, path)
			return domain.Artifact{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		_ = s.storage.Remove(ctx, path)
		return domain.Artifact{}, fmt.Errorf("artifacts: commit: %w", err)
	}
	return stored, nil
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

	artifact, err := s.artifacts.ByID(ctx, req.ArtifactID)
	if err != nil {
		return domain.Artifact{}, err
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

	if req.SHA256 != "" && req.SHA256 != artifact.SHA256 {
		return domain.Artifact{}, domain.NewError(domain.CodeArtifactChecksum,
			"the checksum does not match the stored content").
			WithDetail("expected_sha256", artifact.SHA256).
			WithDetail("reported_sha256", req.SHA256)
	}

	var state string
	err = tx.QueryRow(ctx,
		`UPDATE artifacts SET state = 'finalized'
		 WHERE id = $1 AND state = 'staged'
		 RETURNING state`, artifact.ID).Scan(&state)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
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

	path, err := s.pathOf(ctx, artifactID)
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	content, err := s.storage.Open(ctx, path)
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	return artifact, content, nil
}

// checkQuota verifies the limits of the run and of the project.
func (s *Service) checkQuota(ctx context.Context, run domain.Run, size int64,
	limit int64) error {

	var runBytes int64
	if err := s.pool.QueryRow(ctx,
		`SELECT COALESCE(sum(size), 0) FROM artifacts WHERE run_id = $1`,
		run.ID).Scan(&runBytes); err != nil {
		return fmt.Errorf("artifacts: read run usage: %w", err)
	}
	if runBytes+size > MaxRunBytes {
		return domain.NewError(domain.CodeArtifactTooLarge,
			"the run exceeds the artifact limit of %d bytes", MaxRunBytes).
			WithDetail("limit", MaxRunBytes)
	}

	var projectBytes int64
	if err := s.pool.QueryRow(ctx,
		`SELECT COALESCE(sum(size), 0) FROM artifacts WHERE project_id = $1`,
		projectOf(ctx, s.pool, run.TaskID)).Scan(&projectBytes); err != nil {
		return fmt.Errorf("artifacts: read project usage: %w", err)
	}
	if projectBytes+size > MaxProjectBytes {
		return domain.NewError(domain.CodeArtifactTooLarge,
			"the project exceeds the artifact limit of %d bytes", MaxProjectBytes).
			WithDetail("limit", MaxProjectBytes)
	}
	return nil
}

// insert stores the metadata of a staged artifact.
func (s *Service) insert(ctx context.Context, tx pgx.Tx, artifact domain.Artifact,
	path string) (domain.Artifact, error) {

	var stored domain.Artifact
	err := tx.QueryRow(ctx,
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size,
		    sha256, state, storage_path)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		 RETURNING id, run_id, project_id, name, media_type, size, sha256, state, created_at`,
		artifact.ID, artifact.RunID, artifact.ProjectID, artifact.Name,
		artifact.MediaType, artifact.Size, artifact.SHA256, artifact.State, path).
		Scan(&stored.ID, &stored.RunID, &stored.ProjectID, &stored.Name,
			&stored.MediaType, &stored.Size, &stored.SHA256, &stored.State,
			&stored.CreatedAt)
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("artifacts: insert artifact: %w", err)
	}
	return stored, nil
}

// pathOf returns the storage path of an artifact.
func (s *Service) pathOf(ctx context.Context, artifactID domain.ArtifactID) (string, error) {
	var path *string
	if err := s.pool.QueryRow(ctx,
		`SELECT storage_path FROM artifacts WHERE id = $1`, artifactID).Scan(&path); err != nil {
		return "", fmt.Errorf("artifacts: read storage path: %w", err)
	}
	if path == nil {
		return "", domain.NewError(domain.CodeNotFound,
			"the artifact has no stored content")
	}
	return *path, nil
}

// projectOf returns the project of a task.
func projectOf(ctx context.Context, pool *pgxpool.Pool, taskID domain.TaskID) domain.ProjectID {
	var projectID domain.ProjectID
	if err := pool.QueryRow(ctx, `SELECT project_id FROM tasks WHERE id = $1`,
		taskID).Scan(&projectID); err != nil {
		return ""
	}
	return projectID
}

// storageKey builds the storage key of an artifact.
func storageKey(runID domain.RunID, artifactID domain.ArtifactID) string {
	return filepath.Join(string(runID), string(artifactID))
}

// checksumOf computes the SHA-256 checksum of a stored file.
func checksumOf(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("artifacts: open content: %w", err)
	}
	defer func() { _ = file.Close() }()

	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return "", fmt.Errorf("artifacts: read content: %w", err)
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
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
