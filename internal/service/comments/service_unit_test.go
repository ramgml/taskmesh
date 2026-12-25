package comments_test

import (
	"context"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/comments"
)

// Validation that does not need the database runs before any transaction:
// scope, mandatory request key, body limits and the finding/review pair.
func TestCreateValidationWithoutDatabase(t *testing.T) {
	service := comments.NewService(nil)
	ctx := context.Background()
	taskID := domain.NewTaskID()

	commenter := &auth.Principal{Scopes: []domain.Scope{domain.ScopeTasksComment}}
	noScope := &auth.Principal{Scopes: []domain.Scope{domain.ScopeTasksCreate}}

	if _, err := service.Create(ctx, noScope, comments.CreateRequest{
		TaskID: taskID, Body: "x", RequestKey: "k1",
	}); domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("tasks:create only: code = %q, want forbidden", domain.CodeOf(err))
	}

	reviewerOnly := &auth.Principal{Scopes: []domain.Scope{domain.ScopeReview}}
	if _, err := service.Create(ctx, reviewerOnly, comments.CreateRequest{
		TaskID: taskID, Body: "x", RequestKey: "k2",
	}); domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("review only: code = %q, want forbidden", domain.CodeOf(err))
	}

	cases := []struct {
		name string
		req  comments.CreateRequest
		code domain.ErrorCode
	}{
		{"missing key", comments.CreateRequest{
			TaskID: taskID, Body: "x"}, domain.CodeInvalidRequest},
		{"empty body", comments.CreateRequest{
			TaskID: taskID, Body: "", RequestKey: "k"}, domain.CodeInvalidRequest},
		{"whitespace body", comments.CreateRequest{
			TaskID: taskID, Body: " \n", RequestKey: "k"}, domain.CodeInvalidRequest},
		{"oversized body", comments.CreateRequest{
			TaskID: taskID, Body: strings.Repeat("x", comments.MaxBodyBytes+1),
			RequestKey: "k"}, domain.CodePayloadTooLarge},
		{"finding without review", comments.CreateRequest{
			TaskID: taskID, Body: "x", RequestKey: "k",
			FindingID: ptr(domain.NewReviewFindingID())}, domain.CodeInvalidRequest},
		{"malformed run id", comments.CreateRequest{
			TaskID: taskID, Body: "x", RequestKey: "k",
			RunID: ptr2("not-a-run")}, domain.CodeInvalidRequest},
	}
	for _, tc := range cases {
		if _, err := service.Create(ctx, commenter, tc.req); domain.CodeOf(err) != tc.code {
			t.Errorf("%s: code = %q, want %q (err=%v)", tc.name, domain.CodeOf(err), tc.code, err)
		}
	}
}

func ptr(id domain.ReviewFindingID) *domain.ReviewFindingID { return &id }

func ptr2(value string) *domain.RunID {
	id := domain.RunID(value)
	return &id
}
