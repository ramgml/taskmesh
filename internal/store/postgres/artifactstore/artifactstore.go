// Package artifactstore implements the read-only artifact metadata
// persistence and the transaction-scoped artifact validator.
//
// The repository is read only: the file I/O and the artifact creation belong
// to IMP-301. The validator exists already because a run completion must
// reject references to artifacts that are not finalized or that belong to
// another run (SPEC §25 ART-004, ART-005).
package artifactstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Repository is the read-only artifact metadata persistence.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates an artifact repository on the given pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// ByID returns the metadata of the artifact with the given identifier.
func (r *Repository) ByID(ctx context.Context, id domain.ArtifactID) (domain.Artifact, error) {
	return scanArtifact(r.pool.QueryRow(ctx,
		`SELECT id, run_id, project_id, name, media_type, size, sha256, state, created_at
		 FROM artifacts WHERE id = $1`, id))
}

// ByRun returns the metadata of every artifact of a run.
func (r *Repository) ByRun(ctx context.Context, runID domain.RunID) ([]domain.Artifact, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, run_id, project_id, name, media_type, size, sha256, state, created_at
		 FROM artifacts WHERE run_id = $1 ORDER BY created_at ASC, id ASC`, runID)
	if err != nil {
		return nil, fmt.Errorf("artifactstore: artifacts by run: %w", err)
	}
	defer rows.Close()

	artifacts := make([]domain.Artifact, 0)
	for rows.Next() {
		artifact, err := scanArtifactRow(rows)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, artifact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("artifactstore: iterate artifacts: %w", err)
	}
	return artifacts, nil
}

// Validate checks that every referenced artifact may be used by the run that
// reports it.
//
// An artifact is acceptable when it exists, is finalized and belongs to the
// very same run. The check runs inside the transaction of the completion, so
// the artifact cannot be swapped between the validation and the commit.
//
// The validation only reads the metadata records; it does not touch the
// artifact content.
func (r *Repository) Validate(ctx context.Context, tx pgx.Tx,
	runID domain.RunID, refs []domain.ArtifactRef) error {

	for _, ref := range refs {
		var (
			ownerRun domain.RunID
			state    string
		)
		err := tx.QueryRow(ctx,
			`SELECT run_id, state FROM artifacts WHERE id = $1`, ref.ArtifactID).
			Scan(&ownerRun, &state)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.NewError(domain.CodeNotFound,
				"artifact %s does not exist", ref.ArtifactID).
				WithDetail("artifact_id", string(ref.ArtifactID))
		}
		if err != nil {
			return fmt.Errorf("artifactstore: validate artifact: %w", err)
		}

		if ownerRun != runID {
			return domain.NewError(domain.CodeForbidden,
				"artifact %s belongs to another run", ref.ArtifactID).
				WithDetail("artifact_id", string(ref.ArtifactID)).
				WithDetail("owning_run_id", string(ownerRun))
		}
		if state != domain.ArtifactStateFinalized {
			return domain.NewError(domain.CodeArtifactNotFinalized,
				"artifact %s is not finalized", ref.ArtifactID).
				WithDetail("artifact_id", string(ref.ArtifactID)).
				WithDetail("state", state)
		}
	}
	return nil
}

func scanArtifact(row pgx.Row) (domain.Artifact, error) {
	artifact, err := scanArtifactRow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Artifact{}, domain.ErrNotFound
	}
	return artifact, err
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanArtifactRow(row rowScanner) (domain.Artifact, error) {
	var artifact domain.Artifact
	err := row.Scan(&artifact.ID, &artifact.RunID, &artifact.ProjectID, &artifact.Name,
		&artifact.MediaType, &artifact.Size, &artifact.SHA256, &artifact.State,
		&artifact.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, domain.ErrNotFound
		}
		return domain.Artifact{}, fmt.Errorf("artifactstore: scan artifact: %w", err)
	}
	return artifact, nil
}
