package auth_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
)

type stubStore struct {
	agent domain.Agent
	err   error
}

func (s stubStore) IdentityByTokenHash(context.Context, string) (domain.Agent, error) {
	if s.err != nil {
		return domain.Agent{}, s.err
	}
	return s.agent, nil
}

func TestParseBearerToken(t *testing.T) {
	token, err := auth.ParseBearerToken("Bearer abc123")
	if err != nil {
		t.Fatalf("ParseBearerToken: %v", err)
	}
	if token != "abc123" {
		t.Fatalf("token = %q", token)
	}

	token, err = auth.ParseBearerToken("bearer abc123")
	if err != nil {
		t.Fatalf("scheme must be case-insensitive: %v", err)
	}
	if token != "abc123" {
		t.Fatalf("token = %q", token)
	}
}

func TestParseBearerTokenRejectsGarbage(t *testing.T) {
	for _, header := range []string{"", "   ", "abc123", "Basic abc", "Bearer"} {
		if _, err := auth.ParseBearerToken(header); err == nil {
			t.Errorf("header %q must be rejected", header)
		}
	}
}

func TestTokenIssuerGeneratesDistinctHashes(t *testing.T) {
	issuer := auth.DefaultTokenIssuer()

	token1, hash1, err := issuer.Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	token2, hash2, err := issuer.Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if token1 == token2 {
		t.Fatal("tokens must differ")
	}
	if hash1 == hash2 {
		t.Fatal("hashes must differ")
	}
	if token1 == hash1 {
		t.Fatal("the raw token must not be the stored hash")
	}
	if hash1 != auth.HashToken(token1) {
		t.Fatal("hash must match the token")
	}
}

func TestTokenIssuerRejectsWeakEntropy(t *testing.T) {
	if _, _, err := (auth.TokenIssuer{Bytes: 8}).Generate(); err == nil {
		t.Fatal("weak entropy must be rejected")
	}
}

func TestAuthenticateResolvesPrincipal(t *testing.T) {
	agent := domain.Agent{
		ID:           domain.NewAgentID(),
		ProjectID:    domain.NewProjectID(),
		Name:         "worker",
		Scopes:       []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksExecute},
		Capabilities: []domain.Capability{domain.CapabilityManagedExecution},
	}
	authenticator := &auth.Authenticator{Store: stubStore{agent: agent}}

	principal, err := authenticator.Authenticate(context.Background(), "Bearer tok")
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if principal.AgentID != agent.ID {
		t.Fatalf("agent id = %s", principal.AgentID)
	}
	if !principal.HasScope(domain.ScopeTasksExecute) {
		t.Fatal("execute scope missing")
	}
	if principal.HasScope(domain.ScopeReview) {
		t.Fatal("review scope must not be present")
	}
}

func TestAuthenticateRejectsRevokedIdentity(t *testing.T) {
	now := time.Now()
	agent := domain.Agent{
		ID:        domain.NewAgentID(),
		ProjectID: domain.NewProjectID(),
		RevokedAt: &now,
	}
	authenticator := &auth.Authenticator{Store: stubStore{agent: agent}}

	_, err := authenticator.Authenticate(context.Background(), "Bearer tok")
	if err == nil {
		t.Fatal("revoked identity must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestAuthenticatePropagatesNotFound(t *testing.T) {
	authenticator := &auth.Authenticator{Store: stubStore{err: domain.ErrNotFound}}

	_, err := authenticator.Authenticate(context.Background(), "Bearer tok")
	if err == nil {
		t.Fatal("unknown identity must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeNotFound {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestPrincipalScopeAndCapabilityGuards(t *testing.T) {
	principal := &auth.Principal{
		AgentID:      domain.NewAgentID(),
		ProjectID:    domain.NewProjectID(),
		Scopes:       []domain.Scope{domain.ScopeTasksRead},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
	}

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		t.Fatalf("held scope must pass: %v", err)
	}
	err := principal.RequireScope(domain.ScopeAdministration)
	if err == nil {
		t.Fatal("missing scope must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}

	if err := principal.RequireCapability(domain.CapabilityHTTP); err != nil {
		t.Fatalf("held capability must pass: %v", err)
	}
	err = principal.RequireCapability(domain.CapabilityManagedExecution)
	if err == nil {
		t.Fatal("missing capability must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeCapabilityMismatch {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestRequireProject(t *testing.T) {
	project := domain.NewProjectID()
	principal := &auth.Principal{ProjectID: project}

	if err := principal.RequireProject(project); err != nil {
		t.Fatalf("own project must pass: %v", err)
	}
	err := principal.RequireProject(domain.NewProjectID())
	if err == nil {
		t.Fatal("foreign project must be rejected")
	}
	if domain.CodeOf(err) != domain.CodeProjectForbidden {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestTokensEqual(t *testing.T) {
	if !auth.TokensEqual("abc", "abc") {
		t.Fatal("equal hashes must compare equal")
	}
	if auth.TokensEqual("abc", "abd") {
		t.Fatal("different hashes must not compare equal")
	}
}

func TestMissingTokenIsForbidden(t *testing.T) {
	authenticator := &auth.Authenticator{Store: stubStore{}}
	_, err := authenticator.Authenticate(context.Background(), "")
	if err == nil {
		t.Fatal("missing token must be rejected")
	}
	if !errors.Is(err, auth.ErrMissingToken) {
		t.Fatalf("error = %v", err)
	}
}
