// Package commentstore implements the persistence of immutable task
// comments (SPEC §9.4).
//
// Comments are append-only: there is no update or delete. The read order is
// keyset (created_at DESC, id DESC) through the shared opaque cursor, so a
// page never shifts when a newer comment is inserted between pages.
package commentstore

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
)

// Repository is the task comment persistence.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates a comment repository on the given pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Insert stores a comment inside the caller's transaction and returns the
// stored row with its server timestamp.
func (r *Repository) Insert(ctx context.Context, tx pgx.Tx,
	comment domain.TaskComment) (domain.TaskComment, error) {

	var stored domain.TaskComment
	err := tx.QueryRow(ctx,
		`INSERT INTO task_comments (id, task_id, author_id, run_id, review_id,
			finding_id, body)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)
		 RETURNING id, task_id, author_id, run_id, review_id, finding_id,
		           body, created_at`,
		comment.ID, comment.TaskID, comment.AuthorID, comment.RunID,
		comment.ReviewID, comment.FindingID, comment.Body).
		Scan(&stored.ID, &stored.TaskID, &stored.AuthorID, &stored.RunID,
			&stored.ReviewID, &stored.FindingID, &stored.Body, &stored.CreatedAt)
	if err != nil {
		return domain.TaskComment{}, fmt.Errorf("commentstore: insert: %w", err)
	}
	return stored, nil
}

// CountTx returns the number of comments of a task inside the caller's
// transaction. The caller holds the task row lock, so the count and the
// following insert serialize against other comment creations.
func (r *Repository) CountTx(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID) (int64, error) {

	var count int64
	err := tx.QueryRow(ctx,
		`SELECT count(*) FROM task_comments WHERE task_id = $1`, taskID).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("commentstore: count: %w", err)
	}
	return count, nil
}

// Page is one keyset page of comments.
type Page struct {
	// Comments holds the page rows, newest first. It is never nil.
	Comments []domain.TaskComment
	// NextCursor continues after the last returned row, or nil when the
	// page is the last one.
	NextCursor *postgres.Cursor
}

// ListTx returns one page of a task's comments inside the caller's
// transaction, newest first. A nil cursor reads from the newest comment.
// The limit must be positive; the caller decides the bounds.
func (r *Repository) ListTx(ctx context.Context, tx pgx.Tx, taskID domain.TaskID,
	cursor *postgres.Cursor, limit int) (Page, error) {

	return r.list(ctx, tx, taskID, cursor, limit)
}

// List returns one page of a task's comments, newest first. A nil cursor
// reads from the newest comment.
func (r *Repository) List(ctx context.Context, taskID domain.TaskID,
	cursor *postgres.Cursor, limit int) (Page, error) {

	return r.list(ctx, r.pool, taskID, cursor, limit)
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (r *Repository) list(ctx context.Context, q querier, taskID domain.TaskID,
	cursor *postgres.Cursor, limit int) (Page, error) {

	// Fetch one extra row: its presence proves a next page exists without a
	// second count query.
	query := `SELECT id, task_id, author_id, run_id, review_id, finding_id,
		body, created_at
	 FROM task_comments WHERE task_id = $1`
	args := []any{taskID}
	if cursor != nil {
		args = append(args, cursor.CreatedAt, cursor.ID)
		query += fmt.Sprintf(` AND (created_at, id) < ($%d, $%d)`, len(args)-1, len(args))
	}
	args = append(args, limit+1)
	query += fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT $%d`, len(args))

	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return Page{}, fmt.Errorf("commentstore: list: %w", err)
	}
	defer rows.Close()

	comments := make([]domain.TaskComment, 0, limit)
	for rows.Next() {
		var comment domain.TaskComment
		if err := rows.Scan(&comment.ID, &comment.TaskID, &comment.AuthorID,
			&comment.RunID, &comment.ReviewID, &comment.FindingID, &comment.Body,
			&comment.CreatedAt); err != nil {
			return Page{}, fmt.Errorf("commentstore: scan comment: %w", err)
		}
		comments = append(comments, comment)
	}
	if err := rows.Err(); err != nil {
		return Page{}, fmt.Errorf("commentstore: iterate comments: %w", err)
	}

	page := Page{Comments: comments}
	if len(comments) > limit {
		page.Comments = comments[:limit]
		last := comments[limit-1]
		next := postgres.Cursor{CreatedAt: last.CreatedAt, ID: string(last.ID)}
		page.NextCursor = &next
	}
	return page, nil
}
