//go:build integration

package commentstore_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/commentstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	repo      *commentstore.Repository
	taskID    domain.TaskID
	otherTask domain.TaskID
	runID     domain.RunID
	reviewID  domain.ReviewID
	findingID domain.ReviewFindingID
	agentID   domain.AgentID
	pool      *pgxpool.Pool
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()

	var projectID domain.ProjectID
	if err := h.Pool.QueryRow(ctx,
		`INSERT INTO projects (name) VALUES ('alpha') RETURNING id`).Scan(&projectID); err != nil {
		t.Fatalf("insert project: %v", err)
	}
	var agentID domain.AgentID
	if err := h.Pool.QueryRow(ctx,
		`INSERT INTO agents (project_id, name, token_hash) VALUES ($1, 'w', 'h') RETURNING id`,
		projectID).Scan(&agentID); err != nil {
		t.Fatalf("insert agent: %v", err)
	}
	insertTask := func(title string) domain.TaskID {
		var id domain.TaskID
		if err := h.Pool.QueryRow(ctx,
			`INSERT INTO tasks (project_id, title, status, created_by) VALUES ($1, $2, 'ready', $3) RETURNING id`,
			projectID, title, agentID).Scan(&id); err != nil {
			t.Fatalf("insert task: %v", err)
		}
		return id
	}

	f := &fixture{
		repo:    commentstore.NewRepository(h.Pool),
		taskID:  insertTask("main"),
		agentID: agentID,
		pool:    h.Pool,
	}
	f.otherTask = insertTask("other")

	var runID domain.RunID
	if err := h.Pool.QueryRow(ctx,
		`INSERT INTO task_runs (task_id, task_revision, task_snapshot, agent_id,
			attempt, fencing_token, status, lease_expires_at)
		 VALUES ($1, 1, '{}', $2, 1, 1, 'succeeded', now() + interval '1 hour') RETURNING id`,
		f.taskID, agentID).Scan(&runID); err != nil {
		t.Fatalf("insert run: %v", err)
	}
	f.runID = runID

	var reviewID domain.ReviewID
	if err := h.Pool.QueryRow(ctx,
		`INSERT INTO task_reviews (id, task_id, run_id, task_revision, reviewer_id,
			decision, summary)
		 VALUES ($1, $2, $3, 1, $4, 'approved', 'ok') RETURNING id`,
		domain.NewReviewID(), f.taskID, runID, agentID).Scan(&reviewID); err != nil {
		t.Fatalf("insert review: %v", err)
	}
	f.reviewID = reviewID
	f.findingID = domain.NewReviewFindingID()
	if _, err := h.Pool.Exec(ctx,
		`INSERT INTO review_findings (review_id, finding_id, severity, body)
		 VALUES ($1, $2, 'major', 'note')`, reviewID, f.findingID); err != nil {
		t.Fatalf("insert finding: %v", err)
	}
	return f
}

// insertAt stores one comment with an explicit timestamp inside a fresh
// transaction, bypassing the service: the store contract under test is
// ordering and foreign keys, not the command rules.
func (f *fixture) insertAt(t *testing.T, body, createdAt string) domain.CommentID {
	t.Helper()
	id := domain.NewCommentID()
	_, err := f.pool.Exec(context.Background(),
		`INSERT INTO task_comments (id, task_id, author_id, run_id, review_id,
			finding_id, body, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		id, f.taskID, f.agentID, f.runID, f.reviewID, f.findingID, body, createdAt)
	if err != nil {
		t.Fatalf("insert comment %q: %v", body, err)
	}
	return id
}

func TestKeysetCursorSkipsNothingWhenInsertingBetweenPages(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	ids := make([]domain.CommentID, 0, 5)
	for i := range 5 {
		ids = append(ids, f.insertAt(t, fmt.Sprintf("m%d", i),
			fmt.Sprintf("2026-01-01T00:00:0%dZ", i+1)))
	}

	first, err := f.repo.List(ctx, f.taskID, nil, 2)
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if len(first.Comments) != 2 || first.NextCursor == nil {
		t.Fatalf("first page = %+v", first)
	}
	if first.Comments[0].ID != ids[4] || first.Comments[1].ID != ids[3] {
		t.Fatalf("first page order = %s, %s", first.Comments[0].ID, first.Comments[1].ID)
	}

	// A newer comment arrives between pages: the keyset window must not
	// shift, skip or duplicate the rows already delivered.
	f.insertAt(t, "newest", "2026-01-01T00:00:09Z")

	second, err := f.repo.List(ctx, f.taskID, first.NextCursor, 2)
	if err != nil {
		t.Fatalf("second page: %v", err)
	}
	if len(second.Comments) != 2 || second.NextCursor == nil {
		t.Fatalf("second page = %+v", second)
	}
	if second.Comments[0].ID != ids[2] || second.Comments[1].ID != ids[1] {
		t.Fatalf("second page order = %s, %s", second.Comments[0].ID, second.Comments[1].ID)
	}

	third, err := f.repo.List(ctx, f.taskID, second.NextCursor, 2)
	if err != nil {
		t.Fatalf("third page: %v", err)
	}
	if len(third.Comments) != 1 || third.Comments[0].ID != ids[0] {
		t.Fatalf("third page = %+v", third.Comments)
	}
	if third.NextCursor != nil {
		t.Fatalf("third next cursor = %v, want nil", third.NextCursor)
	}
}

func TestMigrationIndexesExist(t *testing.T) {
	f := newFixture(t)
	rows, err := f.pool.Query(context.Background(),
		`SELECT indexname FROM pg_indexes WHERE tablename = 'task_comments'`)
	if err != nil {
		t.Fatalf("list indexes: %v", err)
	}
	defer rows.Close()
	found := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan index: %v", err)
		}
		found[name] = true
	}
	for _, index := range []string{
		"task_comments_task_created_idx",
		"task_comments_author_created_idx",
		"task_comments_run_created_idx",
		"task_comments_review_created_idx",
	} {
		if !found[index] {
			t.Errorf("index %q is missing (found %v)", index, found)
		}
	}
}

func TestFindingRequiresReviewAtSchemaLevel(t *testing.T) {
	f := newFixture(t)
	_, err := f.pool.Exec(context.Background(),
		`INSERT INTO task_comments (task_id, author_id, finding_id, body)
		 VALUES ($1, $2, $3, 'orphan finding')`, f.taskID, f.agentID, f.findingID)
	if err == nil {
		t.Fatal("finding_id without review_id must be rejected by the schema")
	}
}

func TestLinksBecomeNullWhenRunOrReviewIsDeleted(t *testing.T) {
	ctx := context.Background()

	t.Run("review deletion nulls review and finding but keeps body", func(t *testing.T) {
		f := newFixture(t)
		id := f.insertAt(t, "keep me", "2026-01-01T00:00:01Z")
		if _, err := f.pool.Exec(ctx, `DELETE FROM task_reviews WHERE id = $1`,
			f.reviewID); err != nil {
			t.Fatalf("delete review: %v", err)
		}
		var body string
		var reviewRef *domain.ReviewID
		var findingRef *domain.ReviewFindingID
		err := f.pool.QueryRow(ctx,
			`SELECT body, review_id, finding_id FROM task_comments WHERE id = $1`, id).
			Scan(&body, &reviewRef, &findingRef)
		if err != nil {
			t.Fatalf("read comment: %v", err)
		}
		if body != "keep me" || reviewRef != nil || findingRef != nil {
			t.Fatalf("comment after review delete: body=%q review=%v finding=%v",
				body, reviewRef, findingRef)
		}
	})

	t.Run("run deletion nulls run link", func(t *testing.T) {
		f := newFixture(t)
		// A legacy comment without a review: deleting its run must not
		// touch the body.
		id := domain.NewCommentID()
		if _, err := f.pool.Exec(ctx,
			`INSERT INTO task_comments (id, task_id, author_id, run_id, body)
			 VALUES ($1, $2, $3, $4, 'run note')`,
			id, f.taskID, f.agentID, f.runID); err != nil {
			t.Fatalf("insert comment: %v", err)
		}
		// The review references the run with RESTRICT, so remove it first
		// (its findings cascade, which also nulls nothing here).
		if _, err := f.pool.Exec(ctx, `DELETE FROM task_reviews WHERE id = $1`,
			f.reviewID); err != nil {
			t.Fatalf("delete review: %v", err)
		}
		if _, err := f.pool.Exec(ctx, `DELETE FROM task_runs WHERE id = $1`,
			f.runID); err != nil {
			t.Fatalf("delete run: %v", err)
		}
		var body string
		var runRef *domain.RunID
		if err := f.pool.QueryRow(ctx,
			`SELECT body, run_id FROM task_comments WHERE id = $1`, id).
			Scan(&body, &runRef); err != nil {
			t.Fatalf("read comment: %v", err)
		}
		if body != "run note" || runRef != nil {
			t.Fatalf("comment after run delete: body=%q run=%v", body, runRef)
		}
	})

	t.Run("task deletion cascades and author deletion is restricted", func(t *testing.T) {
		f := newFixture(t)
		f.insertAt(t, "gone with task", "2026-01-01T00:00:01Z")
		if _, err := f.pool.Exec(ctx, `DELETE FROM agents WHERE id = $1`,
			f.agentID); err == nil {
			t.Fatal("author deletion must be restricted while comments reference the agent")
		}
		if _, err := f.pool.Exec(ctx, `DELETE FROM tasks WHERE id = $1`,
			f.taskID); err != nil {
			t.Fatalf("delete task: %v", err)
		}
		var count int
		if err := f.pool.QueryRow(ctx,
			`SELECT count(*) FROM task_comments WHERE task_id = $1`, f.taskID).
			Scan(&count); err != nil {
			t.Fatalf("count comments: %v", err)
		}
		if count != 0 {
			t.Fatalf("comments after task delete = %d, want 0", count)
		}
	})
}
