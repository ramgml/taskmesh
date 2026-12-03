//go:build integration

package admin_test

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/admin"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

func newService(t *testing.T) (*admin.Service, *pgauth.Store) {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	store := pgauth.NewStore(h.Pool)
	return admin.NewService(store), store
}

func TestBootstrapCreatesIdentityAndToken(t *testing.T) {
	service, store := newService(t)
	ctx := context.Background()

	result, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName:  "alpha",
		AgentName:    "worker",
		Scopes:       []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksExecute},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if !result.Created {
		t.Fatal("the identity must be created")
	}
	if result.Token == "" {
		t.Fatal("a token must be issued")
	}

	// The token authenticates the identity.
	authenticator := &auth.Authenticator{Store: store}
	principal, err := authenticator.AuthenticateToken(ctx, result.Token)
	if err != nil {
		t.Fatalf("AuthenticateToken: %v", err)
	}
	if principal.AgentID != result.Agent.ID {
		t.Fatalf("agent = %s, want %s", principal.AgentID, result.Agent.ID)
	}
	if principal.ProjectID != result.Project.ID {
		t.Fatalf("project = %s", principal.ProjectID)
	}
	if !principal.HasScope(domain.ScopeTasksExecute) {
		t.Fatalf("scopes = %v", principal.Scopes)
	}
	if !principal.HasCapability(domain.CapabilityHTTP) {
		t.Fatalf("capabilities = %v", principal.Capabilities)
	}
}

func TestBootstrapIsIdempotentAndDoesNotPrintOldToken(t *testing.T) {
	service, _ := newService(t)
	ctx := context.Background()

	first, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
		Scopes:      []domain.Scope{domain.ScopeTasksRead},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if first.Token == "" {
		t.Fatal("a token must be issued")
	}

	second, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
		Scopes:      []domain.Scope{domain.ScopeTasksRead},
	})
	if err != nil {
		t.Fatalf("Bootstrap again: %v", err)
	}
	if second.Created {
		t.Fatal("the identity must not be created twice")
	}
	if second.Token != "" {
		t.Fatal("the raw token must not be issued again")
	}
	if second.Agent.ID != first.Agent.ID {
		t.Fatalf("agent = %s, want %s", second.Agent.ID, first.Agent.ID)
	}
}

func TestBootstrapRotateIssuesNewToken(t *testing.T) {
	service, store := newService(t)
	ctx := context.Background()

	first, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	rotated, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
		RotateToken: true,
	})
	if err != nil {
		t.Fatalf("Bootstrap with rotation: %v", err)
	}
	if rotated.Token == "" {
		t.Fatal("a rotated token must be issued")
	}
	if rotated.Token == first.Token {
		t.Fatal("the rotated token must differ from the original one")
	}

	authenticator := &auth.Authenticator{Store: store}
	if _, err := authenticator.AuthenticateToken(ctx, first.Token); err == nil {
		t.Fatal("the old token must not authenticate anymore")
	}
	if _, err := authenticator.AuthenticateToken(ctx, rotated.Token); err != nil {
		t.Fatalf("the rotated token must authenticate: %v", err)
	}
}

func TestRevokeTokenBlocksAuthentication(t *testing.T) {
	service, store := newService(t)
	ctx := context.Background()

	result, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	if err := service.RevokeToken(ctx, result.Agent.ID); err != nil {
		t.Fatalf("RevokeToken: %v", err)
	}

	authenticator := &auth.Authenticator{Store: store}
	if _, err := authenticator.AuthenticateToken(ctx, result.Token); err == nil {
		t.Fatal("a revoked token must not authenticate")
	}
}

func TestBootstrapRejectsUnknownScope(t *testing.T) {
	service, _ := newService(t)

	_, err := service.Bootstrap(context.Background(), admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
		Scopes:      []domain.Scope{"not:a:scope"},
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestBootstrapRequiresNames(t *testing.T) {
	service, _ := newService(t)
	ctx := context.Background()

	if _, err := service.Bootstrap(ctx, admin.BootstrapOptions{AgentName: "worker"}); err == nil {
		t.Fatal("an empty project name must be rejected")
	}
	if _, err := service.Bootstrap(ctx, admin.BootstrapOptions{ProjectName: "alpha"}); err == nil {
		t.Fatal("an empty agent name must be rejected")
	}
}

func TestCreateAdditionalProjectAndAgent(t *testing.T) {
	service, store := newService(t)
	ctx := context.Background()

	project, err := service.CreateProject(ctx, "beta")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	agent, token, err := service.CreateAgent(ctx, project.ID, "worker",
		[]domain.Scope{domain.ScopeTasksRead}, nil)
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	if token == "" {
		t.Fatal("a token must be issued")
	}

	authenticator := &auth.Authenticator{Store: store}
	principal, err := authenticator.AuthenticateToken(ctx, token)
	if err != nil {
		t.Fatalf("AuthenticateToken: %v", err)
	}
	if principal.AgentID != agent.ID {
		t.Fatalf("agent = %s", principal.AgentID)
	}
	if principal.ProjectID != project.ID {
		t.Fatalf("project = %s", principal.ProjectID)
	}
}

func TestUpdateGrants(t *testing.T) {
	service, store := newService(t)
	ctx := context.Background()

	result, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName: "alpha",
		AgentName:   "worker",
		Scopes:      []domain.Scope{domain.ScopeTasksRead},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	updated, err := service.UpdateGrants(ctx, result.Agent.ID,
		[]domain.Scope{domain.ScopeTasksRead, domain.ScopeAdministration},
		[]domain.Capability{domain.CapabilityManagedExecution})
	if err != nil {
		t.Fatalf("UpdateGrants: %v", err)
	}
	if len(updated.Scopes) != 2 {
		t.Fatalf("scopes = %v", updated.Scopes)
	}
	if len(updated.Capabilities) != 1 {
		t.Fatalf("capabilities = %v", updated.Capabilities)
	}

	authenticator := &auth.Authenticator{Store: store}
	principal, err := authenticator.AuthenticateToken(ctx, result.Token)
	if err != nil {
		t.Fatalf("AuthenticateToken: %v", err)
	}
	if !principal.HasScope(domain.ScopeAdministration) {
		t.Fatalf("scopes = %v", principal.Scopes)
	}
}

func TestCreateGitProfile(t *testing.T) {
	service, _ := newService(t)
	ctx := context.Background()

	project, err := service.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	profile, err := service.CreateGitProfile(ctx, domain.GitProfile{
		ProjectID:    project.ID,
		Name:         "default",
		SourceRemote: "git@example.com:src.git",
		ResultRemote: "git@example.com:res.git",
		TargetBranch: "main",
		AllowedHosts: []string{"example.com"},
	})
	if err != nil {
		t.Fatalf("CreateGitProfile: %v", err)
	}
	if profile.ResultRefPrefix != domain.DefaultResultRefPrefix {
		t.Fatalf("result ref prefix = %q", profile.ResultRefPrefix)
	}
	if len(profile.AllowedHosts) != 1 || profile.AllowedHosts[0] != "example.com" {
		t.Fatalf("allowed hosts = %v", profile.AllowedHosts)
	}

	profiles, err := service.GitProfiles(ctx, project.ID)
	if err != nil {
		t.Fatalf("GitProfiles: %v", err)
	}
	if len(profiles) != 1 {
		t.Fatalf("profiles = %d, want 1", len(profiles))
	}
}

// TestCreateGitProfileFillsTheAllowlist checks that the hosts of the remotes
// of a profile become the host allowlist of the profile: a worker may not
// publish outside of it (SPEC §26 GIT-003).
func TestCreateGitProfileFillsTheAllowlist(t *testing.T) {
	service, _ := newService(t)
	ctx := context.Background()

	project, err := service.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	profile, err := service.CreateGitProfile(ctx, domain.GitProfile{
		ProjectID:    project.ID,
		Name:         "github",
		SourceRemote: "https://github.com/owner/repo.git",
		ResultRemote: "ssh://git@github.com/owner/repo.git",
		TargetBranch: "main",
	})
	if err != nil {
		t.Fatalf("CreateGitProfile: %v", err)
	}
	if len(profile.AllowedHosts) != 1 || profile.AllowedHosts[0] != "github.com" {
		t.Fatalf("allowed hosts = %v", profile.AllowedHosts)
	}
}

// TestCreateGitProfileRejectsARemoteOutsideTheAllowlist checks that a remote
// outside the host allowlist of the profile is refused.
func TestCreateGitProfileRejectsARemoteOutsideTheAllowlist(t *testing.T) {
	service, _ := newService(t)
	ctx := context.Background()

	project, err := service.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	_, err = service.CreateGitProfile(ctx, domain.GitProfile{
		ProjectID:    project.ID,
		Name:         "mixed",
		SourceRemote: "https://github.com/owner/repo.git",
		ResultRemote: "https://git.sourcecraft.dev/owner/repo.git",
		TargetBranch: "main",
		AllowedHosts: []string{"github.com"},
	})
	if err == nil {
		t.Fatal("a remote outside the allowlist must be refused")
	}
}

// TestUpdateGitProfileChangesTheRemotesAndTheAllowlist checks that a profile
// of a project is updated in place: the tasks refer to it by name.
func TestUpdateGitProfileChangesTheRemotesAndTheAllowlist(t *testing.T) {
	service, _ := newService(t)
	ctx := context.Background()

	project, err := service.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	profile, err := service.CreateGitProfile(ctx, domain.GitProfile{
		ProjectID:    project.ID,
		Name:         "sourcecraft",
		SourceRemote: "https://git.sourcecraft.dev/owner/repo.git",
		ResultRemote: "https://git.sourcecraft.dev/owner/repo.git",
		TargetBranch: "main",
	})
	if err != nil {
		t.Fatalf("CreateGitProfile: %v", err)
	}

	updated, err := service.UpdateGitProfile(ctx, domain.GitProfile{
		ID:              profile.ID,
		ProjectID:       project.ID,
		Name:            profile.Name,
		SourceRemote:    "https://github.com/owner/repo.git",
		ResultRemote:    "https://github.com/owner/repo.git",
		TargetBranch:    "main",
		AllowedHosts:    []string{"github.com"},
		ResultRefPrefix: profile.ResultRefPrefix,
	})
	if err != nil {
		t.Fatalf("UpdateGitProfile: %v", err)
	}
	if updated.SourceRemote != "https://github.com/owner/repo.git" {
		t.Fatalf("source remote = %q", updated.SourceRemote)
	}
	if len(updated.AllowedHosts) != 1 || updated.AllowedHosts[0] != "github.com" {
		t.Fatalf("allowed hosts = %v", updated.AllowedHosts)
	}
}

func TestCreateGitProfileRequiresRemotes(t *testing.T) {
	service, _ := newService(t)
	ctx := context.Background()

	project, err := service.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	_, err = service.CreateGitProfile(ctx, domain.GitProfile{
		ProjectID:    project.ID,
		Name:         "default",
		SourceRemote: "git@example.com:src.git",
		TargetBranch: "main",
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}
