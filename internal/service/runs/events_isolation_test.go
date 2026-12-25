//go:build integration

package runs_test

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
)

// foreignPrincipal stores an agent of another project with tasks:read.
func (f *fixture) foreignPrincipal(t *testing.T) *auth.Principal {
	t.Helper()
	ctx := context.Background()
	store := pgauth.NewStore(f.harness.Pool)
	project, err := store.CreateProject(ctx, "foreign-events")
	if err != nil {
		t.Fatalf("CreateProject foreign: %v", err)
	}
	agent, err := store.CreateAgent(ctx, domain.Agent{
		ProjectID:    project.ID,
		Name:         "foreign-reader",
		Scopes:       []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksExecute},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    "foreign-reader-hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent foreign: %v", err)
	}
	return &auth.Principal{
		AgentID:      agent.ID,
		ProjectID:    agent.ProjectID,
		Name:         agent.Name,
		Scopes:       agent.Scopes,
		Capabilities: agent.Capabilities,
	}
}

// TestEventsUnfilteredIsProjectIsolated covers N-FND-14 at the service
// layer: an unfiltered event list returns only events of the principal's
// project and never another project's events.
func TestEventsUnfilteredIsProjectIsolated(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, _ := f.claimTask(t)

	foreign := f.foreignPrincipal(t)
	events, err := f.runs.Events(ctx, foreign, eventstore.Filter{})
	if err != nil {
		t.Fatalf("foreign unfiltered Events: %v", err)
	}
	for _, event := range events {
		if event.TaskID != nil && *event.TaskID == task.ID {
			t.Fatalf("foreign unfiltered list leaked another project's event: %+v", event)
		}
	}
	if len(events) != 0 {
		t.Fatalf("foreign unfiltered events = %d, want 0 (foreign project has no events)", len(events))
	}

	// The owner still sees its own events without filters.
	own, err := f.runs.Events(ctx, f.principal, eventstore.Filter{})
	if err != nil {
		t.Fatalf("own unfiltered Events: %v", err)
	}
	found := false
	for _, event := range own {
		if event.TaskID != nil && *event.TaskID == task.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("own unfiltered list is missing own task events: %+v", own)
	}
}
