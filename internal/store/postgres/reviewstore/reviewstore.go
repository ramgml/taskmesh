// Package reviewstore implements the persistence of reviews and findings.
//
// Reviews are immutable: the record binds the decision to a run, a task
// revision and a head commit (SPEC §26.2).
package reviewstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Repository is the review persistence.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates a review repository on the given pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Save stores a review with its findings.
//
// The review and the findings are written in one transaction, so a review
// never exists without its findings.
func (r *Repository) Save(ctx context.Context, tx pgx.Tx, review domain.Review) (domain.Review, error) {
	var (
		stored      domain.Review
		head        *string
		resolvedRaw []byte
	)
	resolvedJSON, err := json.Marshal(orEmptyFindingIDs(review.ResolvedFindingIDs))
	if err != nil {
		return domain.Review{}, fmt.Errorf("reviewstore: encode resolved finding ids: %w", err)
	}
	err = tx.QueryRow(ctx,
		`INSERT INTO task_reviews (id, task_id, run_id, task_revision, head_commit,
			reviewer_id, decision, summary, resolved_finding_ids)
		 VALUES ($1, $2, $3, $4, NULLIF($5, ''), $6, $7, $8, $9)
		 RETURNING id, task_id, run_id, task_revision, head_commit, reviewer_id,
			          decision, summary, created_at, resolved_finding_ids`,
		review.ID, review.TaskID, review.RunID, review.TaskRevision, review.HeadCommit,
		review.ReviewerID, string(review.Decision), review.Summary, resolvedJSON).
		Scan(&stored.ID, &stored.TaskID, &stored.RunID, &stored.TaskRevision,
			&head, &stored.ReviewerID, &stored.Decision, &stored.Summary,
			&stored.CreatedAt, &resolvedRaw)
	if err != nil {
		return domain.Review{}, fmt.Errorf("reviewstore: save review: %w", err)
	}
	if head != nil {
		stored.HeadCommit = *head
	}
	// No separate content column: the alias always mirrors TaskRevision
	// (the content token) on save.
	stored.ContentRevision = stored.TaskRevision
	stored.ResolvedFindingIDs, err = decodeFindingIDs(resolvedRaw)
	if err != nil {
		return domain.Review{}, err
	}

	stored.Findings = make([]domain.ReviewFinding, 0, len(review.Findings))
	for _, finding := range review.Findings {
		if err := r.saveFinding(ctx, tx, stored.ID, finding); err != nil {
			return domain.Review{}, err
		}
		stored.Findings = append(stored.Findings, finding)
	}
	return stored, nil
}

func (r *Repository) saveFinding(ctx context.Context, tx pgx.Tx,
	reviewID domain.ReviewID, finding domain.ReviewFinding) error {

	var id domain.ReviewFindingID
	err := tx.QueryRow(ctx,
		`INSERT INTO review_findings (review_id, finding_id, severity, path, line, body, required)
		 VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, 0), $6, $7)
		 RETURNING id`,
		reviewID, finding.ID, finding.Severity, finding.Path, finding.Line,
		finding.Body, finding.Required).Scan(&id)
	if err != nil {
		return fmt.Errorf("reviewstore: save finding: %w", err)
	}
	return nil
}

// ByID returns the review with the given identifier together with its
// findings.
func (r *Repository) ByID(ctx context.Context, id domain.ReviewID) (domain.Review, error) {
	review, err := scanReview(r.pool.QueryRow(ctx,
		`SELECT id, task_id, run_id, task_revision, head_commit, reviewer_id,
		        decision, summary, created_at, resolved_finding_ids
		 FROM task_reviews WHERE id = $1`, id))
	if err != nil {
		return domain.Review{}, err
	}

	findings, err := r.findings(ctx, review.ID)
	if err != nil {
		return domain.Review{}, err
	}
	review.Findings = findings
	return review, nil
}

// ByRun returns the review that was created for the given run.
func (r *Repository) ByRun(ctx context.Context, runID domain.RunID) (domain.Review, error) {
	review, err := scanReview(r.pool.QueryRow(ctx,
		`SELECT id, task_id, run_id, task_revision, head_commit, reviewer_id,
		        decision, summary, created_at, resolved_finding_ids
		 FROM task_reviews WHERE run_id = $1`, runID))
	if err != nil {
		return domain.Review{}, err
	}

	findings, err := r.findings(ctx, review.ID)
	if err != nil {
		return domain.Review{}, err
	}
	review.Findings = findings
	return review, nil
}

// ByTaskTx returns the reviews of a task inside an open transaction.
func (r *Repository) ByTaskTx(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID) ([]domain.Review, error) {

	rows, err := tx.Query(ctx,
		`SELECT id, task_id, run_id, task_revision, head_commit, reviewer_id,
		        decision, summary, created_at, resolved_finding_ids
		 FROM task_reviews WHERE task_id = $1
		 ORDER BY created_at DESC, id DESC`, taskID)
	if err != nil {
		return nil, fmt.Errorf("reviewstore: reviews by task: %w", err)
	}
	defer rows.Close()

	reviews := make([]domain.Review, 0)
	for rows.Next() {
		review, err := scanReview(rows)
		if err != nil {
			return nil, err
		}
		reviews = append(reviews, review)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reviewstore: iterate reviews: %w", err)
	}
	for i := range reviews {
		findings, err := r.findingsTx(ctx, tx, reviews[i].ID)
		if err != nil {
			return nil, err
		}
		reviews[i].Findings = findings
	}
	return reviews, nil
}

// ByTask returns the reviews of a task, newest first, together with
// their findings in the store order.
func (r *Repository) ByTask(ctx context.Context, taskID domain.TaskID) ([]domain.Review, error) {
	return r.byTask(ctx, taskID, 0)
}

// ByTaskLimited returns at most limit reviews of a task, newest first,
// together with their findings in the store order. A non-positive limit
// returns every review, exactly like ByTask.
func (r *Repository) ByTaskLimited(ctx context.Context, taskID domain.TaskID,
	limit int) ([]domain.Review, error) {

	return r.byTask(ctx, taskID, limit)
}

func (r *Repository) byTask(ctx context.Context, taskID domain.TaskID,
	limit int) ([]domain.Review, error) {

	query := `SELECT id, task_id, run_id, task_revision, head_commit, reviewer_id,
		        decision, summary, created_at, resolved_finding_ids
		 FROM task_reviews WHERE task_id = $1 ORDER BY created_at DESC, id DESC`
	args := []any{taskID}
	if limit > 0 {
		query += ` LIMIT $2`
		args = append(args, limit)
	}
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("reviewstore: reviews by task: %w", err)
	}
	defer rows.Close()

	reviews := make([]domain.Review, 0)
	for rows.Next() {
		review, err := scanReviewRow(rows)
		if err != nil {
			return nil, err
		}
		reviews = append(reviews, review)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reviewstore: iterate reviews: %w", err)
	}
	for i := range reviews {
		findings, err := r.findings(ctx, reviews[i].ID)
		if err != nil {
			return nil, err
		}
		reviews[i].Findings = findings
	}
	return reviews, nil
}

func (r *Repository) findings(ctx context.Context, reviewID domain.ReviewID) ([]domain.ReviewFinding, error) {
	return r.findingsIn(ctx, r.pool, reviewID)
}

// findingsTx returns the findings of a review inside an open transaction.
func (r *Repository) findingsTx(ctx context.Context, tx pgx.Tx,
	reviewID domain.ReviewID) ([]domain.ReviewFinding, error) {
	return r.findingsIn(ctx, tx, reviewID)
}

// findingsIn reads the findings of a review through the given querier.
func (r *Repository) findingsIn(ctx context.Context, q querier,
	reviewID domain.ReviewID) ([]domain.ReviewFinding, error) {
	rows, err := q.Query(ctx,
		`SELECT finding_id, severity, path, line, body, required
		 FROM review_findings WHERE review_id = $1 ORDER BY finding_id`, reviewID)
	if err != nil {
		return nil, fmt.Errorf("reviewstore: findings: %w", err)
	}
	defer rows.Close()

	findings := make([]domain.ReviewFinding, 0)
	for rows.Next() {
		var (
			finding domain.ReviewFinding
			path    *string
			line    *int
		)
		if err := rows.Scan(&finding.ID, &finding.Severity, &path, &line,
			&finding.Body, &finding.Required); err != nil {
			return nil, fmt.Errorf("reviewstore: scan finding: %w", err)
		}
		if path != nil {
			finding.Path = *path
		}
		if line != nil {
			finding.Line = *line
		}
		findings = append(findings, finding)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reviewstore: iterate findings: %w", err)
	}
	return findings, nil
}

func scanReview(row pgx.Row) (domain.Review, error) {
	review, err := scanReviewRow(row)
	if err != nil {
		return domain.Review{}, err
	}
	return review, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanReviewRow(row rowScanner) (domain.Review, error) {
	var (
		review      domain.Review
		decision    string
		head        *string
		resolvedRaw []byte
	)
	err := row.Scan(&review.ID, &review.TaskID, &review.RunID, &review.TaskRevision,
		&head, &review.ReviewerID, &decision, &review.Summary,
		&review.CreatedAt, &resolvedRaw)
	if err != nil {
		if err == pgx.ErrNoRows {
			return domain.Review{}, domain.ErrNotFound
		}
		return domain.Review{}, fmt.Errorf("reviewstore: scan review: %w", err)
	}
	if head != nil {
		review.HeadCommit = *head
	}
	// No separate content column: the alias always mirrors TaskRevision
	// (the content token) on read.
	review.ContentRevision = review.TaskRevision
	review.Decision = domain.ReviewDecision(decision)
	review.Findings = []domain.ReviewFinding{}
	review.ResolvedFindingIDs, err = decodeFindingIDs(resolvedRaw)
	if err != nil {
		return domain.Review{}, err
	}
	return review, nil
}

// orEmptyFindingIDs normalizes a nil list to the empty array, so a
// review without resolved findings is stored and returned as [] rather
// than null, exactly like findings.
func orEmptyFindingIDs(ids []domain.ReviewFindingID) []domain.ReviewFindingID {
	if ids == nil {
		return []domain.ReviewFindingID{}
	}
	return ids
}

// decodeFindingIDs decodes the resolved_finding_ids jsonb column.
// Historical rows and a null value read as the empty array.
func decodeFindingIDs(raw []byte) ([]domain.ReviewFindingID, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return []domain.ReviewFindingID{}, nil
	}
	var ids []domain.ReviewFindingID
	if err := json.Unmarshal(raw, &ids); err != nil {
		return nil, fmt.Errorf("reviewstore: decode resolved finding ids: %w", err)
	}
	return orEmptyFindingIDs(ids), nil
}

// querier is the common part of a pool and a transaction.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}
