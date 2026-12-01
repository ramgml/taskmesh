// Package gitstore implements the persistence of the Git result manifests.
//
// A result manifest is immutable: it records the full base and head commits
// and the unique result ref of a run (SPEC §26).
package gitstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Repository is the Git result persistence.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates a Git result repository on the given pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Manifest is an immutable Git result manifest.
type Manifest struct {
	ID             domain.ArtifactID
	RunID          domain.RunID
	GitProfileID   domain.GitProfileID
	Delivery       string
	BaseCommit     string
	HeadCommit     string
	ResultRef      string
	TargetBranch   string
	BundleArtifact *domain.ArtifactID
	InputResults   []domain.GitInputResult
	Integration    *domain.IntegrationManifest
	Checks         []string
	Verification   domain.VerificationLevel
	// CreatedAt is the database timestamp of the manifest.
	CreatedAt time.Time
}

// Save stores the result manifest of a run.
//
// The manifest is written once. A second attempt to write the manifest of
// the same run is rejected, so a result cannot be silently replaced.
func (r *Repository) Save(ctx context.Context, tx pgx.Tx, manifest Manifest) (Manifest, error) {
	inputs, err := json.Marshal(orEmptyInputs(manifest.InputResults))
	if err != nil {
		return Manifest{}, fmt.Errorf("gitstore: encode input results: %w", err)
	}
	integration, err := json.Marshal(manifest.Integration)
	if err != nil {
		return Manifest{}, fmt.Errorf("gitstore: encode integration: %w", err)
	}
	checks, err := json.Marshal(orEmptyStrings(manifest.Checks))
	if err != nil {
		return Manifest{}, fmt.Errorf("gitstore: encode checks: %w", err)
	}

	row := tx.QueryRow(ctx,
		`INSERT INTO run_git_results (
			run_id, git_profile_id, delivery, base_commit, head_commit, result_ref,
			target_branch, bundle_artifact_id, input_results, integration, checks, verification)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		 RETURNING id, run_id, git_profile_id, delivery, base_commit, head_commit,
			          result_ref, target_branch, bundle_artifact_id, input_results,
			          integration, checks, verification, created_at`,
		manifest.RunID, manifest.GitProfileID, manifest.Delivery, manifest.BaseCommit,
		manifest.HeadCommit, manifest.ResultRef, manifest.TargetBranch,
		manifest.BundleArtifact, inputs, integration, checks, string(manifest.Verification))

	return scanManifest(row)
}

// ByRun returns the result manifest of a run.
func (r *Repository) ByRun(ctx context.Context, runID domain.RunID) (Manifest, error) {
	return scanManifest(r.pool.QueryRow(ctx,
		`SELECT id, run_id, git_profile_id, delivery, base_commit, head_commit,
		        result_ref, target_branch, bundle_artifact_id, input_results,
		        integration, checks, verification, created_at
		 FROM run_git_results WHERE run_id = $1`, runID))
}

// ByResultRef returns the result manifest stored for the given result ref
// inside a Git profile.
func (r *Repository) ByResultRef(ctx context.Context, profileID domain.GitProfileID,
	resultRef string) (Manifest, error) {
	return scanManifest(r.pool.QueryRow(ctx,
		`SELECT id, run_id, git_profile_id, delivery, base_commit, head_commit,
		        result_ref, target_branch, bundle_artifact_id, input_results,
		        integration, checks, verification, created_at
		 FROM run_git_results WHERE git_profile_id = $1 AND result_ref = $2`,
		profileID, resultRef))
}

// ByResultRefTx returns the result manifest stored for the given result ref
// inside an open transaction.
func (r *Repository) ByResultRefTx(ctx context.Context, tx pgx.Tx,
	profileID domain.GitProfileID, resultRef string) (Manifest, error) {
	return scanManifest(tx.QueryRow(ctx,
		`SELECT id, run_id, git_profile_id, delivery, base_commit, head_commit,
		        result_ref, target_branch, bundle_artifact_id, input_results,
		        integration, checks, verification, created_at
		 FROM run_git_results WHERE git_profile_id = $1 AND result_ref = $2`,
		profileID, resultRef))
}

// IsUniqueViolation reports whether the error is a unique constraint
// violation.
func IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return false
}

func scanManifest(row pgx.Row) (Manifest, error) {
	var (
		manifest     Manifest
		inputs       []byte
		integration  []byte
		checks       []byte
		verification string
	)

	err := row.Scan(&manifest.ID, &manifest.RunID, &manifest.GitProfileID, &manifest.Delivery,
		&manifest.BaseCommit, &manifest.HeadCommit, &manifest.ResultRef,
		&manifest.TargetBranch, &manifest.BundleArtifact, &inputs, &integration, &checks,
		&verification, &manifest.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Manifest{}, domain.ErrNotFound
		}
		return Manifest{}, fmt.Errorf("gitstore: scan manifest: %w", err)
	}

	manifest.Verification = domain.VerificationLevel(verification)

	if len(inputs) > 0 {
		if err := json.Unmarshal(inputs, &manifest.InputResults); err != nil {
			return Manifest{}, fmt.Errorf("gitstore: decode input results: %w", err)
		}
	}
	if len(integration) > 0 && string(integration) != "null" {
		var decoded domain.IntegrationManifest
		if err := json.Unmarshal(integration, &decoded); err != nil {
			return Manifest{}, fmt.Errorf("gitstore: decode integration: %w", err)
		}
		manifest.Integration = &decoded
	}
	if len(checks) > 0 {
		if err := json.Unmarshal(checks, &manifest.Checks); err != nil {
			return Manifest{}, fmt.Errorf("gitstore: decode checks: %w", err)
		}
	}
	return manifest, nil
}

func orEmptyInputs(values []domain.GitInputResult) []domain.GitInputResult {
	if values == nil {
		return []domain.GitInputResult{}
	}
	return values
}

func orEmptyStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
