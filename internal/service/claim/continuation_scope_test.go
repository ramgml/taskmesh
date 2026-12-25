//go:build integration

package claim_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
)

// noReadPrincipal stores an agent of the fixture project with
// tasks:create and tasks:execute but without tasks:read.
func (f *fixture) noReadPrincipal(t *testing.T) *auth.Principal {
	t.Helper()
	store := pgauth.NewStore(f.harness.Pool)
	agent, err := store.CreateAgent(context.Background(), domain.Agent{
		ProjectID:    f.principal.ProjectID,
		Name:         "no-read-worker",
		Scopes:       []domain.Scope{domain.ScopeTasksCreate, domain.ScopeTasksExecute},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    "no-read-worker-hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent no-read: %v", err)
	}
	return &auth.Principal{
		AgentID:      agent.ID,
		ProjectID:    agent.ProjectID,
		Name:         agent.Name,
		Scopes:       agent.Scopes,
		Capabilities: agent.Capabilities,
	}
}

// TestClaimWithoutTasksReadHidesContinuation covers the findings delivery
// authorization rule: reading findings requires tasks:read on every point,
// including the claim continuation. A principal without the scope still
// claims the task (the run still continues the reviewed run), but the
// continuation block is not disclosed; a replay of the stored response
// keeps the block absent.
func TestClaimWithoutTasksReadHidesContinuation(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	const secretBody = "BODY-DO-NOT-LEAK"
	finding := domain.ReviewFinding{
		ID: domain.NewReviewFindingID(), Severity: "major",
		Path: "main.go", Line: 7, Body: secretBody, Required: true,
	}
	task, firstRun, review := f.setupChangesRequested(t,
		[]domain.ReviewFinding{finding})

	// Expire the preference window so the other agent may claim.
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE tasks SET preferred_until = now() - interval '1 second' WHERE id = $1`,
		task.ID); err != nil {
		t.Fatalf("expire preferred_until: %v", err)
	}

	noRead := f.noReadPrincipal(t)
	req := claim.Request{TaskID: &task.ID, RequestKey: "no-read-rework-claim"}
	result, err := f.service.Claim(ctx, noRead, req)
	if err != nil {
		t.Fatalf("Claim without tasks:read must succeed: %v", err)
	}
	if !result.Claimed {
		t.Fatal("the rework task must be claimed without tasks:read")
	}
	if result.Continuation != nil {
		t.Fatalf("claim without tasks:read disclosed the continuation: %+v",
			result.Continuation)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("Marshal result: %v", err)
	}
	if strings.Contains(string(encoded), secretBody) {
		t.Fatalf("claim without tasks:read leaked findings: %s", encoded)
	}
	// The run itself still continues the reviewed run.
	if result.Run.ContinuationOf == nil || *result.Run.ContinuationOf != firstRun.ID {
		t.Fatalf("run continuation_of = %v, want %s", result.Run.ContinuationOf, firstRun.ID)
	}
	if result.Run.ReviewID == nil || *result.Run.ReviewID != review.ID {
		t.Fatalf("run review_id = %v, want %s", result.Run.ReviewID, review.ID)
	}

	// A replay returns the stored response: same run, still no block.
	replayed, err := f.service.Claim(ctx, noRead, req)
	if err != nil {
		t.Fatalf("Claim replay: %v", err)
	}
	if replayed.Run.ID != result.Run.ID {
		t.Fatalf("replay run = %s, want %s", replayed.Run.ID, result.Run.ID)
	}
	if replayed.Continuation != nil {
		t.Fatalf("replay disclosed the continuation: %+v", replayed.Continuation)
	}
	encodedReplay, err := json.Marshal(replayed)
	if err != nil {
		t.Fatalf("Marshal replay: %v", err)
	}
	if strings.Contains(string(encodedReplay), secretBody) {
		t.Fatalf("replay leaked findings: %s", encodedReplay)
	}
	if got := f.countRuns(t, task.ID); got != 2 {
		t.Fatalf("runs = %d, want 2 (reviewed run + one rework run)", got)
	}

	// The same cycle claimed by a principal with tasks:read discloses the
	// block.
	task2, firstRun2, review2 := f.setupChangesRequested(t,
		[]domain.ReviewFinding{{
			ID: domain.NewReviewFindingID(), Severity: "major",
			Path: "main.go", Line: 8, Body: "visible finding", Required: true,
		}})
	withRead, err := f.service.Claim(ctx, f.principal,
		claim.Request{TaskID: &task2.ID, RequestKey: "with-read-rework-claim"})
	if err != nil {
		t.Fatalf("Claim with tasks:read: %v", err)
	}
	if !withRead.Claimed {
		t.Fatal("the rework task must be claimed with tasks:read")
	}
	assertContinuation(t, withRead, firstRun2, review2)
}
