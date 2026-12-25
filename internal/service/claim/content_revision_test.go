//go:build integration

package claim_test

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
)

// TestContentRevisionAcrossPatchClaimAndReview drives one task through a
// content PATCH, claim, completion and review and checks the two numbers
// stay separate: content grows only on the PATCH, the run binds to the
// content revision, and the review accepts the content token but not the
// lifecycle revision (CR-1).
func TestContentRevisionAcrossPatchClaimAndReview(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "Christi", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	if task.Revision != 1 || task.ContentRevision != 1 {
		t.Fatalf("created revision/content = %d/%d, want 1/1",
			task.Revision, task.ContentRevision)
	}

	// A content PATCH grows both numbers.
	title := "renamed"
	patched, err := f.tasks.Update(ctx, f.principal, tasks.UpdateRequest{
		TaskID: task.ID, ExpectedRevision: task.Revision, Title: &title,
	})
	if err != nil {
		t.Fatalf("content PATCH: %v", err)
	}
	if patched.Revision != 2 || patched.ContentRevision != 2 {
		t.Fatalf("after content PATCH revision/content = %d/%d, want 2/2",
			patched.Revision, patched.ContentRevision)
	}

	// A PATCH repeating the current values is lifecycle-only.
	title = "renamed"
	patched, err = f.tasks.Update(ctx, f.principal, tasks.UpdateRequest{
		TaskID: task.ID, ExpectedRevision: patched.Revision, Title: &title,
	})
	if err != nil {
		t.Fatalf("no-op PATCH: %v", err)
	}
	if patched.Revision != 3 || patched.ContentRevision != 2 {
		t.Fatalf("after no-op PATCH revision/content = %d/%d, want 3/2",
			patched.Revision, patched.ContentRevision)
	}

	// Claim binds the run and its snapshot to the content revision; the
	// snapshot also keeps the lifecycle revision at claim time.
	result, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if result.Run.TaskRevision != 2 {
		t.Fatalf("run task_revision = %d, want content 2", result.Run.TaskRevision)
	}
	if result.Run.TaskLifecycleRevision == nil || *result.Run.TaskLifecycleRevision != 3 {
		t.Fatalf("run task_lifecycle_revision = %v, want 3",
			result.Run.TaskLifecycleRevision)
	}
	if result.Run.TaskSnapshot.ContentRevision != 2 || result.Run.TaskSnapshot.Revision != 3 {
		t.Fatalf("snapshot content/revision = %d/%d, want 2/3",
			result.Run.TaskSnapshot.ContentRevision, result.Run.TaskSnapshot.Revision)
	}
	if result.Task.Revision != 4 || result.Task.ContentRevision != 2 {
		t.Fatalf("claimed task revision/content = %d/%d, want 4/2",
			result.Task.Revision, result.Task.ContentRevision)
	}

	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: result.Run.ID, FencingToken: result.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	// The lifecycle revision (5 now) is not a content token.
	_, err = f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: result.Run.ID, TaskRevision: 5,
		Decision: domain.ReviewDecisionApproved, Summary: "wrong token",
	})
	if domain.CodeOf(err) != domain.CodeInvalidState {
		t.Fatalf("review with lifecycle token: code = %q, want invalid_state", domain.CodeOf(err))
	}

	reviewed, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: result.Run.ID, TaskRevision: result.Run.TaskRevision,
		Decision: domain.ReviewDecisionApproved, Summary: "looks good",
	})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if reviewed.Review.TaskRevision != 2 {
		t.Fatalf("review task_revision = %d, want content 2", reviewed.Review.TaskRevision)
	}
	if reviewed.Review.ContentRevision != 2 {
		t.Fatalf("review content_revision = %d, want alias of task_revision 2",
			reviewed.Review.ContentRevision)
	}
	if reviewed.Task.ContentRevision != 2 {
		t.Fatalf("task content after review = %d, want 2", reviewed.Task.ContentRevision)
	}
	if reviewed.Task.Revision != 6 {
		t.Fatalf("task revision after review = %d, want 6 (lifecycle only)",
			reviewed.Task.Revision)
	}
}

// TestContinuationAfterContentPatchKeepsHistoricalReviewToken is the
// stale_review regression (CR-2 coordinator decision): a content PATCH
// between a changes-requested review and the rework claim must not fail
// the claim. The continuation block keeps the historical review token
// (task_revision/content_revision), while the new run's snapshot carries
// the task's current content revision.
func TestContinuationAfterContentPatchKeepsHistoricalReviewToken(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, firstRun, review := f.setupChangesRequested(t, []domain.ReviewFinding{
		{ID: domain.NewReviewFindingID(), Severity: "major", Body: "fix it", Required: true},
	})

	// Move the content after the review: both numbers grow.
	current, err := f.tasks.Get(ctx, f.principal, review.TaskID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	title := "revised requirements"
	patched, err := f.tasks.Update(ctx, f.principal, tasks.UpdateRequest{
		TaskID: current.ID, ExpectedRevision: current.Revision, Title: &title,
	})
	if err != nil {
		t.Fatalf("content PATCH after review: %v", err)
	}
	if patched.ContentRevision <= review.TaskRevision {
		t.Fatalf("patched content_revision = %d, want > review token %d",
			patched.ContentRevision, review.TaskRevision)
	}

	result, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &current.ID})
	if err != nil {
		t.Fatalf("rework claim after content PATCH: %v", err)
	}
	if result.Continuation == nil {
		t.Fatal("rework claim must carry a continuation block")
	}
	if result.Continuation.TaskRevision != review.TaskRevision ||
		result.Continuation.ContentRevision != review.TaskRevision {
		t.Fatalf("continuation token = %d/%d, want historical review token %d",
			result.Continuation.TaskRevision, result.Continuation.ContentRevision,
			review.TaskRevision)
	}
	if result.Run.ContinuationOf == nil || *result.Run.ContinuationOf != firstRun.ID {
		t.Fatalf("run continuation_of = %v, want %s", result.Run.ContinuationOf, firstRun.ID)
	}
	if result.Run.TaskSnapshot.ContentRevision != patched.ContentRevision {
		t.Fatalf("new snapshot content_revision = %d, want current %d",
			result.Run.TaskSnapshot.ContentRevision, patched.ContentRevision)
	}
	if result.Run.TaskRevision != patched.ContentRevision {
		t.Fatalf("new run task_revision = %d, want current content %d",
			result.Run.TaskRevision, patched.ContentRevision)
	}
}
