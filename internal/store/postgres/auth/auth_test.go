//go:build integration

package postgresauth_test

import (
	"context"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

func newStore(t *testing.T) (*pgauth.Store, *testkit.Harness) {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	return pgauth.NewStore(h.Pool), h
}

func createAgent(t *testing.T, store *pgauth.Store, scopes []domain.Scope, capabilities []domain.Capability) (domain.Agent, string) {
	t.Helper()
	project, err := store.CreateProject(context.Background(), "p-"+t.Name())
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	issuer := auth.DefaultTokenIssuer()
	token, hash, err := issuer.Generate()
	if err != nil {
		t.Fatalf("generate token: %v", err)
	}
	agent, err := store.CreateAgent(context.Background(), domain.Agent{
		ProjectID:    project.ID,
		Name:         "agent-" + t.Name(),
		Scopes:       scopes,
		Capabilities: capabilities,
		TokenHash:    hash,
	})
	if err != nil {
		t.Fatalf("create agent: %v", err)
	}
	return agent, token
}

func TestCreateProjectAndAgent(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()

	project, err := store.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	if project.ID.Zero() {
		t.Fatal("project id must be set")
	}

	found, err := store.ProjectByName(ctx, "alpha")
	if err != nil {
		t.Fatalf("ProjectByName: %v", err)
	}
	if found.ID != project.ID {
		t.Fatalf("project id = %s, want %s", found.ID, project.ID)
	}
}

func TestCreateAgentStoresOnlyTokenHash(t *testing.T) {
	store, h := newStore(t)
	agent, token := createAgent(t, store, []domain.Scope{domain.ScopeTasksRead}, nil)

	var stored string
	if err := h.QueryRow("SELECT token_hash FROM agents WHERE id = $1", agent.ID).Scan(&stored); err != nil {
		t.Fatalf("read token hash: %v", err)
	}
	if stored == token {
		t.Fatal("the raw token must not be stored")
	}
	if stored != auth.HashToken(token) {
		t.Fatal("the stored value must be the hash of the token")
	}
}

func TestAuthenticateResolvesIdentity(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()

	agent, token := createAgent(t, store,
		[]domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksExecute},
		[]domain.Capability{domain.CapabilityManagedExecution})

	authenticator := &auth.Authenticator{Store: store}
	principal, err := authenticator.Authenticate(ctx, "Bearer "+token)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if principal.AgentID != agent.ID {
		t.Fatalf("agent id = %s, want %s", principal.AgentID, agent.ID)
	}
	if !principal.HasScope(domain.ScopeTasksExecute) {
		t.Fatal("execute scope must be present")
	}
	if !principal.HasCapability(domain.CapabilityManagedExecution) {
		t.Fatal("managed capability must be present")
	}
}

func TestAuthenticateRejectsUnknownToken(t *testing.T) {
	store, _ := newStore(t)
	authenticator := &auth.Authenticator{Store: store}

	_, err := authenticator.Authenticate(context.Background(), "Bearer unknown")
	if err == nil {
		t.Fatal("unknown token must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeNotFound {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestAuthenticateRejectsRevokedToken(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()

	agent, token := createAgent(t, store, []domain.Scope{domain.ScopeTasksRead}, nil)
	if err := store.RevokeToken(ctx, agent.ID, time.Now()); err != nil {
		t.Fatalf("RevokeToken: %v", err)
	}

	authenticator := &auth.Authenticator{Store: store}
	_, err := authenticator.Authenticate(ctx, "Bearer "+token)
	if err == nil {
		t.Fatal("revoked token must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestRotateTokenInvalidatesOldToken(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()

	agent, oldToken := createAgent(t, store, []domain.Scope{domain.ScopeTasksRead}, nil)

	issuer := auth.DefaultTokenIssuer()
	newToken, newHash, err := issuer.Generate()
	if err != nil {
		t.Fatalf("generate token: %v", err)
	}
	if err := store.RotateToken(ctx, agent.ID, newHash); err != nil {
		t.Fatalf("RotateToken: %v", err)
	}

	authenticator := &auth.Authenticator{Store: store}
	if _, err := authenticator.Authenticate(ctx, "Bearer "+oldToken); err == nil {
		t.Fatal("the rotated token must be rejected")
	}
	if _, err := authenticator.Authenticate(ctx, "Bearer "+newToken); err != nil {
		t.Fatalf("the new token must be accepted: %v", err)
	}
}

func TestProjectBoundaryIsEnforced(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()

	agent, _ := createAgent(t, store, []domain.Scope{domain.ScopeTasksRead}, nil)
	other, err := store.CreateProject(ctx, "other-"+t.Name())
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	principal := &auth.Principal{AgentID: agent.ID, ProjectID: agent.ProjectID}
	if err := principal.RequireProject(agent.ProjectID); err != nil {
		t.Fatalf("own project must be allowed: %v", err)
	}
	err = principal.RequireProject(other.ID)
	if err == nil {
		t.Fatal("foreign project must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeProjectForbidden {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestGitProfileIsStoredWithoutCredentials(t *testing.T) {
	store, _ := newStore(t)
	ctx := context.Background()

	project, err := store.CreateProject(ctx, "git-"+t.Name())
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	profile, err := store.CreateGitProfile(ctx, domain.GitProfile{
		ID:              domain.NewGitProfileID(),
		ProjectID:       project.ID,
		Name:            "github",
		SourceRemote:    "https://github.com/example/source.git",
		ResultRemote:    "https://github.com/example/results.git",
		TargetBranch:    "main",
		ResultRefPrefix: domain.DefaultResultRefPrefix,
		AllowedHosts:    []string{"github.com"},
	})
	if err != nil {
		t.Fatalf("CreateGitProfile: %v", err)
	}

	found, err := store.GitProfileByID(ctx, profile.ID)
	if err != nil {
		t.Fatalf("GitProfileByID: %v", err)
	}
	if found.SourceRemote != profile.SourceRemote {
		t.Fatalf("source remote = %q", found.SourceRemote)
	}
	if len(found.AllowedHosts) != 1 || found.AllowedHosts[0] != "github.com" {
		t.Fatalf("allowed hosts = %v", found.AllowedHosts)
	}
}
