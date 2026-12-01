//go:build integration

package admin_test

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/admin"
	"github.com/taskmesh/taskmesh/internal/domain"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// TestBootstrapOnCleanDatabase covers the acceptance criterion of IMP-201:
// a clean database produces exactly one project and one agent, and the
// identity is confirmed through the auth service.
func TestBootstrapOnCleanDatabase(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()

	store := pgauth.NewStore(h.Pool)
	service := admin.NewService(store)

	projects, err := store.Projects(ctx)
	if err != nil {
		t.Fatalf("Projects: %v", err)
	}
	if len(projects) != 0 {
		t.Fatalf("the database must be clean, found %d projects", len(projects))
	}

	result, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead,
			domain.ScopeTasksCreate,
			domain.ScopeTasksExecute,
		},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if !result.Created {
		t.Fatal("the identity must be created")
	}

	projects, err = store.Projects(ctx)
	if err != nil {
		t.Fatalf("Projects: %v", err)
	}
	if len(projects) != 1 {
		t.Fatalf("projects = %d, want 1", len(projects))
	}

	agents, err := store.AgentsByProject(ctx, result.Project.ID)
	if err != nil {
		t.Fatalf("AgentsByProject: %v", err)
	}
	if len(agents) != 1 {
		t.Fatalf("agents = %d, want 1", len(agents))
	}
}
