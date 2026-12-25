//go:build integration

package reviewstore_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/reviewstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	repo    *reviewstore.Repository
	taskID  domain.TaskID
	runID   domain.RunID
	agentID domain.AgentID
	harness *testkit.Harness
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})

	projectID := h.InsertRow("projects", []string{"name"}, []any{"p-" + t.Name()})
	agentID := h.InsertRow("agents",
		[]string{"project_id", "name", "token_hash", "scopes", "capabilities"},
		[]any{projectID, "a-" + t.Name(), "hash-" + t.Name(), []string{"tasks:review"}, []string{}})
	taskID := h.InsertRow("tasks",
		[]string{"project_id", "title", "status", "created_by"},
		[]any{projectID, "task", "review", agentID})
	runID := h.InsertRow("task_runs",
		[]string{"task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at", "finished_at"},
		[]any{taskID, 3, `{}`, agentID, 1, 1, "succeeded",
			h.DBTime().Add(300000000000), h.DBTime()})

	return fixture{
		repo:    reviewstore.NewRepository(h.Pool),
		taskID:  domain.TaskID(taskID),
		runID:   domain.RunID(runID),
		agentID: domain.AgentID(agentID),
		harness: h,
	}
}

func (f fixture) review(decision domain.ReviewDecision) domain.Review {
	return domain.Review{
		ID:           domain.NewReviewID(),
		TaskID:       f.taskID,
		RunID:        f.runID,
		TaskRevision: 3,
		HeadCommit:   "head0000000000000000000000000000000000",
		ReviewerID:   f.agentID,
		Decision:     decision,
		Summary:      "looks good",
		Findings: []domain.ReviewFinding{
			{
				ID:       domain.NewReviewFindingID(),
				Severity: "major",
				Path:     "main.go",
				Line:     42,
				Body:     "missing error handling",
				Required: true,
			},
			{
				ID:       domain.NewReviewFindingID(),
				Severity: "minor",
				Body:     "naming",
			},
		},
	}
}

func TestSaveReviewWithFindings(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	review := f.review(domain.ReviewDecisionChangesRequested)

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	saved, err := f.repo.Save(ctx, tx, review)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.ByID(ctx, saved.ID)
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if loaded.Decision != domain.ReviewDecisionChangesRequested {
		t.Fatalf("decision = %q", loaded.Decision)
	}
	if loaded.TaskRevision != 3 {
		t.Fatalf("task revision = %d", loaded.TaskRevision)
	}
	if loaded.HeadCommit != review.HeadCommit {
		t.Fatalf("head commit = %q", loaded.HeadCommit)
	}
	if len(loaded.Findings) != 2 {
		t.Fatalf("findings = %d, want 2", len(loaded.Findings))
	}

	var required int
	for _, finding := range loaded.Findings {
		if finding.Required {
			required++
		}
	}
	if required != 1 {
		t.Fatalf("required findings = %d, want 1", required)
	}
}

func TestByRunReturnsReview(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Save(ctx, tx, f.review(domain.ReviewDecisionApproved)); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.ByRun(ctx, f.runID)
	if err != nil {
		t.Fatalf("ByRun: %v", err)
	}
	if loaded.Decision != domain.ReviewDecisionApproved {
		t.Fatalf("decision = %q", loaded.Decision)
	}
}

func TestByTaskReturnsReviews(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Save(ctx, tx, f.review(domain.ReviewDecisionApproved)); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	reviews, err := f.repo.ByTask(ctx, f.taskID)
	if err != nil {
		t.Fatalf("ByTask: %v", err)
	}
	if len(reviews) != 1 {
		t.Fatalf("reviews = %d, want 1", len(reviews))
	}
}

func TestMissingReviewReturnsNotFound(t *testing.T) {
	f := newFixture(t)
	_, err := f.repo.ByID(context.Background(), domain.NewReviewID())
	if domain.CodeOf(err) != domain.CodeNotFound {
		t.Fatalf("code = %q, want not_found", domain.CodeOf(err))
	}
}

func TestSaveReviewWithResolvedFindingIDs(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	review := f.review(domain.ReviewDecisionApproved)
	resolved := []domain.ReviewFindingID{review.Findings[1].ID, review.Findings[0].ID}
	review.ResolvedFindingIDs = resolved

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	saved, err := f.repo.Save(ctx, tx, review)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if len(saved.ResolvedFindingIDs) != 2 || saved.ResolvedFindingIDs[0] != resolved[0] {
		t.Fatalf("saved resolved = %v, want %v", saved.ResolvedFindingIDs, resolved)
	}

	byID, err := f.repo.ByID(ctx, saved.ID)
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	byRun, err := f.repo.ByRun(ctx, f.runID)
	if err != nil {
		t.Fatalf("ByRun: %v", err)
	}
	byTask, err := f.repo.ByTask(ctx, f.taskID)
	if err != nil {
		t.Fatalf("ByTask: %v", err)
	}
	if len(byTask) != 1 {
		t.Fatalf("ByTask reviews = %d, want 1", len(byTask))
	}
	for label, loaded := range map[string]domain.Review{
		"ByID": byID, "ByRun": byRun, "ByTask": byTask[0],
	} {
		if len(loaded.ResolvedFindingIDs) != 2 ||
			loaded.ResolvedFindingIDs[0] != resolved[0] ||
			loaded.ResolvedFindingIDs[1] != resolved[1] {
			t.Fatalf("%s resolved = %v, want %v", label, loaded.ResolvedFindingIDs, resolved)
		}
	}
}

func TestReviewWithoutResolvedFindingIDsReadsEmpty(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	// A historical row written without the new column gets the empty
	// array from the column default (migration 00007).
	reviewID := domain.NewReviewID()
	if _, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO task_reviews (id, task_id, run_id, task_revision,
			reviewer_id, decision, summary)
		 VALUES ($1, $2, $3, 3, $4, 'approved', 'historical')`,
		reviewID, f.taskID, f.runID, f.agentID); err != nil {
		t.Fatalf("insert historical review: %v", err)
	}

	loaded, err := f.repo.ByID(ctx, reviewID)
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if loaded.ResolvedFindingIDs == nil || len(loaded.ResolvedFindingIDs) != 0 {
		t.Fatalf("resolved = %v, want empty non-nil", loaded.ResolvedFindingIDs)
	}
}
