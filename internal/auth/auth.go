// Package auth provides the authentication and authorization layer of
// TaskMesh.
//
// A single principal model is shared by the REST transport and the Remote MCP
// transport. Harness identity is never an authorization identity: the agent
// identity and its scopes decide access (SPEC §23 SEC-004).
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Errors returned by the authentication layer.
var (
	// ErrMissingToken is returned when no bearer token was supplied.
	ErrMissingToken = domain.NewError(domain.CodeForbidden, "missing bearer token")
	// ErrInvalidToken is returned when the token does not match any identity.
	ErrInvalidToken = domain.NewError(domain.CodeForbidden, "invalid bearer token")
	// ErrRevokedToken is returned when the identity was revoked.
	ErrRevokedToken = domain.NewError(domain.CodeForbidden, "token revoked")
	// ErrProjectForbidden is returned when the identity may not access a project.
	ErrProjectForbidden = domain.NewError(domain.CodeProjectForbidden, "project is not accessible")
	// ErrScopeRequired is returned when the identity lacks a required scope.
	ErrScopeRequired = domain.NewError(domain.CodeForbidden, "missing scope")
	// ErrCapabilityRequired is returned when the identity lacks a capability.
	ErrCapabilityRequired = domain.NewError(domain.CodeCapabilityMismatch, "missing capability")
)

// Principal is the authenticated identity of a request.
type Principal struct {
	// AgentID is the authenticated agent.
	AgentID domain.AgentID
	// ProjectID is the project the agent belongs to.
	ProjectID domain.ProjectID
	// Name is the human readable agent name.
	Name string
	// Scopes are the authorization scopes of the identity.
	Scopes []domain.Scope
	// Capabilities are the proven capabilities of the identity.
	Capabilities []domain.Capability
}

// HasScope reports whether the principal holds the given scope.
func (p *Principal) HasScope(scope domain.Scope) bool {
	for _, held := range p.Scopes {
		if held == scope {
			return true
		}
	}
	return false
}

// HasCapability reports whether the principal holds the given capability.
func (p *Principal) HasCapability(capability domain.Capability) bool {
	for _, held := range p.Capabilities {
		if held == capability {
			return true
		}
	}
	return false
}

// RequireScope returns forbidden unless the principal holds the scope.
func (p *Principal) RequireScope(scope domain.Scope) error {
	if p.HasScope(scope) {
		return nil
	}
	return domain.NewError(domain.CodeForbidden, "scope %q is required", scope).
		WithDetail("scope", string(scope))
}

// RequireCapability returns capability_mismatch unless the principal holds
// the capability.
func (p *Principal) RequireCapability(capability domain.Capability) error {
	if p.HasCapability(capability) {
		return nil
	}
	return domain.NewError(domain.CodeCapabilityMismatch, "capability %q is required", capability).
		WithDetail("capability", string(capability))
}

// RequireProject returns project_forbidden unless the principal belongs to
// the project.
func (p *Principal) RequireProject(projectID domain.ProjectID) error {
	if p.ProjectID == projectID {
		return nil
	}
	return domain.ErrProjectForbidden
}

// TokenIssuer generates bearer tokens and their stored hashes.
type TokenIssuer struct {
	// Prefix is prepended to generated tokens.
	Prefix string
	// Bytes is the entropy of a generated token.
	Bytes int
}

// DefaultTokenIssuer returns the default issuer.
func DefaultTokenIssuer() TokenIssuer {
	return TokenIssuer{Prefix: "tm_", Bytes: 32}
}

// Generate returns a new token and the hash that must be stored.
//
// The raw token is returned to the caller exactly once and MUST NOT be
// written to logs, events or artifacts (SPEC §23 SEC-005).
func (t TokenIssuer) Generate() (token string, hash string, err error) {
	if t.Bytes < 16 {
		return "", "", errors.New("auth: token entropy must be at least 16 bytes")
	}
	buf := make([]byte, t.Bytes)
	if _, err := rand.Read(buf); err != nil {
		return "", "", fmt.Errorf("auth: read random bytes: %w", err)
	}
	token = t.Prefix + base64.RawURLEncoding.EncodeToString(buf)
	return token, HashToken(token), nil
}

// HashToken returns the stored hash of a bearer token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// TokensEqual compares two token hashes in constant time.
func TokensEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// ParseBearerToken extracts the token of an Authorization header value.
//
// The header format is "Bearer <token>".
func ParseBearerToken(header string) (string, error) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return "", ErrMissingToken
	}
	parts := strings.Fields(trimmed)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", ErrMissingToken
	}
	if parts[1] == "" {
		return "", ErrMissingToken
	}
	return parts[1], nil
}

// IdentityStore loads agent identities by token hash.
type IdentityStore interface {
	// IdentityByTokenHash returns the identity with the given token hash.
	IdentityByTokenHash(ctx context.Context, hash string) (domain.Agent, error)
}

// Authenticator resolves bearer tokens into principals.
type Authenticator struct {
	// Store loads the identities.
	Store IdentityStore
	// TokenTTL bounds the lifetime of an issued token. Zero means that
	// the token lives until it is revoked.
	TokenTTL time.Duration
}

// Authenticate resolves the identity of a request.
func (a *Authenticator) Authenticate(ctx context.Context, authorizationHeader string) (*Principal, error) {
	token, err := ParseBearerToken(authorizationHeader)
	if err != nil {
		return nil, err
	}

	identity, err := a.Store.IdentityByTokenHash(ctx, HashToken(token))
	if err != nil {
		if domErr, ok := domain.AsError(err); ok {
			return nil, domErr
		}
		return nil, domain.WrapError(domain.CodeNotFound, err, "identity not found")
	}

	if identity.RevokedAt != nil {
		return nil, ErrRevokedToken
	}

	return &Principal{
		AgentID:      identity.ID,
		ProjectID:    identity.ProjectID,
		Name:         identity.Name,
		Scopes:       identity.Scopes,
		Capabilities: identity.Capabilities,
	}, nil
}

// AuthenticateToken resolves an identity from a raw token.
//
// It is used by the administrative CLI and by tests that already hold the
// raw token.
func (a *Authenticator) AuthenticateToken(ctx context.Context, token string) (*Principal, error) {
	return a.Authenticate(ctx, "Bearer "+token)
}
