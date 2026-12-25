//go:build integration

package tasks_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
)

// insertComment stores one comment with an explicit timestamp directly.
func (f *fixture) insertComment(t *testing.T, taskID domain.TaskID, body, createdAt string) domain.CommentID {
	t.Helper()
	id := domain.NewCommentID()
	if _, err := f.pool.Pool.Exec(context.Background(),
		`INSERT INTO task_comments (id, task_id, author_id, body, created_at)
		 VALUES ($1, $2, $3, $4, $5)`,
		id, taskID, f.principal.AgentID, body, createdAt); err != nil {
		t.Fatalf("insert comment: %v", err)
	}
	return id
}

func TestGetDetailCommentsPreview(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "preview"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	ids := make([]domain.CommentID, 0, 3)
	for i := range 3 {
		ids = append(ids, f.insertComment(t, task.ID, fmt.Sprintf("m%d", i),
			fmt.Sprintf("2026-01-01T00:00:0%dZ", i+1)))
	}

	// Default preview: newest first, all three, no cursor.
	detail, err := f.service.GetDetail(ctx, f.principal, task.ID, 0)
	if err != nil {
		t.Fatalf("GetDetail: %v", err)
	}
	if len(detail.Comments) != 3 || detail.CommentsNextCursor != nil {
		t.Fatalf("default preview = %+v cursor=%v", detail.Comments, detail.CommentsNextCursor)
	}
	if detail.Comments[0].ID != ids[2] || detail.Comments[2].ID != ids[0] {
		t.Fatalf("preview order wrong: %+v", detail.Comments)
	}

	// Suppressed preview: limit 0 yields empty comments and a null cursor,
	// while the reviews projection is untouched.
	zero := 0
	suppressed, err := f.service.GetDetailWithOptions(ctx, f.principal, task.ID, tasks.DetailOptions{
		CommentsLimit: &zero,
	})
	if err != nil {
		t.Fatalf("suppressed: %v", err)
	}
	if len(suppressed.Comments) != 0 || suppressed.CommentsNextCursor != nil {
		t.Fatalf("suppressed preview = %+v cursor=%v", suppressed.Comments, suppressed.CommentsNextCursor)
	}
	if suppressed.Comments == nil {
		t.Fatal("suppressed comments must be an empty array, not nil")
	}

	// Bounded preview continues with its own cursor.
	two := 2
	page, err := f.service.GetDetailWithOptions(ctx, f.principal, task.ID, tasks.DetailOptions{
		CommentsLimit: &two,
	})
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Comments) != 2 || page.CommentsNextCursor == nil {
		t.Fatalf("page = %+v cursor=%v", page.Comments, page.CommentsNextCursor)
	}
	rest, err := f.service.GetDetailWithOptions(ctx, f.principal, task.ID, tasks.DetailOptions{
		CommentsLimit:  &two,
		CommentsCursor: *page.CommentsNextCursor,
	})
	if err != nil {
		t.Fatalf("rest: %v", err)
	}
	if len(rest.Comments) != 1 || rest.Comments[0].ID != ids[0] || rest.CommentsNextCursor != nil {
		t.Fatalf("rest page = %+v cursor=%v", rest.Comments, rest.CommentsNextCursor)
	}

	// Invalid limits and a cursor on a suppressed preview are rejected.
	tooBig := tasks.MaxCommentsLimit + 1
	if _, err := f.service.GetDetailWithOptions(ctx, f.principal, task.ID, tasks.DetailOptions{
		CommentsLimit: &tooBig,
	}); domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("too big limit: code = %q", domain.CodeOf(err))
	}
	if _, err := f.service.GetDetailWithOptions(ctx, f.principal, task.ID, tasks.DetailOptions{
		CommentsLimit:  &zero,
		CommentsCursor: *page.CommentsNextCursor,
	}); domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("cursor with suppressed preview: code = %q", domain.CodeOf(err))
	}
	if _, err := f.service.GetDetailWithOptions(ctx, f.principal, task.ID, tasks.DetailOptions{
		CommentsCursor: "junk",
	}); domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("bad cursor: code = %q", domain.CodeOf(err))
	}
}
