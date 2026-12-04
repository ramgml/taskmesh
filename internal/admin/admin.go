// Package admin implements the administrative application service of
// TaskMesh.
//
// The service owns the credential lifecycle: projects, agents, Git remote
// profiles, scopes and capabilities, token rotation and revocation.
//
// Raw bearer tokens are returned exactly once. They are never stored, never
// logged and never written to events or artifacts (SPEC §23 SEC-005).
package admin

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
)

// Service is the administrative application service.
type Service struct {
	store  *pgauth.Store
	issuer auth.TokenIssuer
}

// NewService creates an administrative service.
func NewService(store *pgauth.Store) *Service {
	return &Service{store: store, issuer: auth.DefaultTokenIssuer()}
}

// BootstrapResult is the result of a bootstrap run.
type BootstrapResult struct {
	// Project is the created or reused project.
	Project domain.Project
	// Agent is the created or reused agent.
	Agent domain.Agent
	// Token is the raw bearer token. It is empty when the agent already
	// existed and no rotation was requested.
	Token string
	// Created reports whether the identity was created by this call.
	Created bool
}

// BootstrapOptions describe the identity to create.
type BootstrapOptions struct {
	// ProjectName is the name of the project.
	ProjectName string
	// AgentName is the name of the agent.
	AgentName string
	// Scopes are the authorization scopes of the agent.
	Scopes []domain.Scope
	// Capabilities are the proven capabilities of the agent.
	Capabilities []domain.Capability
	// RotateToken issues a new token for an existing agent.
	RotateToken bool
}

// Bootstrap creates the project and the agent on a clean database.
//
// When the identities already exist, the call is idempotent: the existing
// identities are returned and no new token is issued unless the caller asks
// for a rotation. The raw token of an existing agent is never printed again.
func (s *Service) Bootstrap(ctx context.Context, opts BootstrapOptions) (BootstrapResult, error) {
	if strings.TrimSpace(opts.ProjectName) == "" {
		return BootstrapResult{}, domain.NewError(domain.CodeInvalidRequest,
			"project name must not be empty")
	}
	if strings.TrimSpace(opts.AgentName) == "" {
		return BootstrapResult{}, domain.NewError(domain.CodeInvalidRequest,
			"agent name must not be empty")
	}
	for _, scope := range opts.Scopes {
		if !scope.Valid() {
			return BootstrapResult{}, domain.NewError(domain.CodeInvalidRequest,
				"unknown scope %q", scope)
		}
	}
	for _, capability := range opts.Capabilities {
		if !capability.Valid() {
			return BootstrapResult{}, domain.NewError(domain.CodeInvalidRequest,
				"unknown capability %q", capability)
		}
	}

	project, err := s.store.ProjectByName(ctx, opts.ProjectName)
	switch {
	case err == nil:
		// The project exists.
	case errors.Is(err, domain.ErrNotFound):
		project, err = s.store.CreateProject(ctx, opts.ProjectName)
		if err != nil {
			return BootstrapResult{}, err
		}
	default:
		return BootstrapResult{}, err
	}

	agent, err := s.agentByName(ctx, project.ID, opts.AgentName)
	switch {
	case err == nil:
		if !opts.RotateToken {
			return BootstrapResult{Project: project, Agent: agent}, nil
		}
		token, hash, err := s.issuer.Generate()
		if err != nil {
			return BootstrapResult{}, fmt.Errorf("admin: generate token: %w", err)
		}
		if err := s.store.RotateToken(ctx, agent.ID, hash); err != nil {
			return BootstrapResult{}, err
		}
		agent.TokenHash = hash
		return BootstrapResult{Project: project, Agent: agent, Token: token}, nil
	case errors.Is(err, domain.ErrNotFound):
	default:
		return BootstrapResult{}, err
	}

	token, hash, err := s.issuer.Generate()
	if err != nil {
		return BootstrapResult{}, fmt.Errorf("admin: generate token: %w", err)
	}

	created, err := s.store.CreateAgent(ctx, domain.Agent{
		ProjectID:    project.ID,
		Name:         opts.AgentName,
		Scopes:       opts.Scopes,
		Capabilities: opts.Capabilities,
		TokenHash:    hash,
	})
	if err != nil {
		return BootstrapResult{}, err
	}
	return BootstrapResult{
		Project: project,
		Agent:   created,
		Token:   token,
		Created: true,
	}, nil
}

// CreateProject creates an additional project.
func (s *Service) CreateProject(ctx context.Context, name string) (domain.Project, error) {
	if strings.TrimSpace(name) == "" {
		return domain.Project{}, domain.NewError(domain.CodeInvalidRequest,
			"project name must not be empty")
	}
	return s.store.CreateProject(ctx, name)
}

// CreateAgent creates an additional agent in an existing project.
func (s *Service) CreateAgent(ctx context.Context, projectID domain.ProjectID,
	name string, scopes []domain.Scope, capabilities []domain.Capability) (domain.Agent, string, error) {

	if strings.TrimSpace(name) == "" {
		return domain.Agent{}, "", domain.NewError(domain.CodeInvalidRequest,
			"agent name must not be empty")
	}
	if _, err := s.store.ProjectByID(ctx, projectID); err != nil {
		return domain.Agent{}, "", err
	}

	token, hash, err := s.issuer.Generate()
	if err != nil {
		return domain.Agent{}, "", fmt.Errorf("admin: generate token: %w", err)
	}
	agent, err := s.store.CreateAgent(ctx, domain.Agent{
		ProjectID:    projectID,
		Name:         name,
		Scopes:       scopes,
		Capabilities: capabilities,
		TokenHash:    hash,
	})
	if err != nil {
		return domain.Agent{}, "", err
	}
	return agent, token, nil
}

// RotateToken issues a new token for an agent and revokes the old one.
func (s *Service) RotateToken(ctx context.Context, agentID domain.AgentID) (string, error) {
	token, hash, err := s.issuer.Generate()
	if err != nil {
		return "", fmt.Errorf("admin: generate token: %w", err)
	}
	if err := s.store.RotateToken(ctx, agentID, hash); err != nil {
		return "", err
	}
	return token, nil
}

// RevokeToken revokes the token of an agent.
func (s *Service) RevokeToken(ctx context.Context, agentID domain.AgentID) error {
	return s.store.RevokeToken(ctx, agentID, nowUTC())
}

// CreateGitProfile registers a Git remote profile of a project.
//
// The profile never carries credentials: the remote URLs are plain Git
// addresses and the allowed hosts are checked separately (SPEC §26 GIT-001).
func (s *Service) CreateGitProfile(ctx context.Context, profile domain.GitProfile) (domain.GitProfile, error) {
	if strings.TrimSpace(profile.Name) == "" {
		return domain.GitProfile{}, domain.NewError(domain.CodeInvalidRequest,
			"git profile name must not be empty")
	}
	if strings.TrimSpace(profile.SourceRemote) == "" || strings.TrimSpace(profile.ResultRemote) == "" {
		return domain.GitProfile{}, domain.NewError(domain.CodeInvalidRequest,
			"git profile remotes must not be empty")
	}
	if strings.TrimSpace(profile.TargetBranch) == "" {
		return domain.GitProfile{}, domain.NewError(domain.CodeInvalidRequest,
			"git profile target branch must not be empty")
	}
	if profile.ResultRefPrefix == "" {
		profile.ResultRefPrefix = domain.DefaultResultRefPrefix
	}
	// The allowlist of the hosts of the profile is the boundary of the
	// project: a worker may not publish outside of it (SPEC §26 GIT-003).
	// When the operator does not name the hosts, the hosts of the remotes
	// of the profile are the allowlist.
	if len(profile.AllowedHosts) == 0 {
		for _, remote := range []string{profile.SourceRemote, profile.ResultRemote} {
			host := githandoff.RemoteHost(remote)
			if host == "" {
				continue
			}
			if !containsHost(profile.AllowedHosts, host) {
				profile.AllowedHosts = append(profile.AllowedHosts, host)
			}
		}
	}
	for _, remote := range []string{profile.SourceRemote, profile.ResultRemote} {
		host := githandoff.RemoteHost(remote)
		if host == "" {
			continue
		}
		if !containsHost(profile.AllowedHosts, host) {
			return domain.GitProfile{}, domain.NewError(domain.CodeInvalidRequest,
				"the host of the remote is outside the allowlist of the profile").
				WithDetail("remote", remote).
				WithDetail("allowed_hosts", strings.Join(profile.AllowedHosts, ","))
		}
	}
	if _, err := s.store.ProjectByID(ctx, profile.ProjectID); err != nil {
		return domain.GitProfile{}, err
	}
	return s.store.CreateGitProfile(ctx, profile)
}

// UpdateGitProfile changes the remotes and the host allowlist of a Git
// remote profile of a project.
//
// The name of the profile stays: the tasks of the project refer to it, and a
// task that runs keeps the profile it was started with.
func (s *Service) UpdateGitProfile(ctx context.Context, profile domain.GitProfile) (domain.GitProfile, error) {
	if strings.TrimSpace(profile.SourceRemote) == "" || strings.TrimSpace(profile.ResultRemote) == "" {
		return domain.GitProfile{}, domain.NewError(domain.CodeInvalidRequest,
			"git profile remotes must not be empty")
	}
	if strings.TrimSpace(profile.TargetBranch) == "" {
		return domain.GitProfile{}, domain.NewError(domain.CodeInvalidRequest,
			"git profile target branch must not be empty")
	}
	if profile.ResultRefPrefix == "" {
		profile.ResultRefPrefix = domain.DefaultResultRefPrefix
	}
	if len(profile.AllowedHosts) == 0 {
		for _, remote := range []string{profile.SourceRemote, profile.ResultRemote} {
			host := githandoff.RemoteHost(remote)
			if host == "" {
				continue
			}
			if !containsHost(profile.AllowedHosts, host) {
				profile.AllowedHosts = append(profile.AllowedHosts, host)
			}
		}
	}
	for _, remote := range []string{profile.SourceRemote, profile.ResultRemote} {
		host := githandoff.RemoteHost(remote)
		if host == "" {
			continue
		}
		if !containsHost(profile.AllowedHosts, host) {
			return domain.GitProfile{}, domain.NewError(domain.CodeInvalidRequest,
				"the host of the remote is outside the allowlist of the profile").
				WithDetail("remote", remote).
				WithDetail("allowed_hosts", strings.Join(profile.AllowedHosts, ","))
		}
	}
	return s.store.UpdateGitProfile(ctx, profile)
}

// containsHost reports whether the host is in the list.
func containsHost(hosts []string, host string) bool {
	for _, value := range hosts {
		if strings.EqualFold(strings.TrimSpace(value), host) {
			return true
		}
	}
	return false
}

// GitProfiles returns the Git remote profiles of a project.
func (s *Service) GitProfiles(ctx context.Context, projectID domain.ProjectID) ([]domain.GitProfile, error) {
	return s.store.GitProfilesByProject(ctx, projectID)
}

// agentByName returns the agent of a project with the given name.
func (s *Service) agentByName(ctx context.Context, projectID domain.ProjectID,
	name string) (domain.Agent, error) {
	return s.store.AgentByName(ctx, projectID, name)
}

// Projects returns every project.
func (s *Service) Projects(ctx context.Context) ([]domain.Project, error) {
	return s.store.Projects(ctx)
}

// Agents returns the agents of a project.
func (s *Service) Agents(ctx context.Context, projectID domain.ProjectID) ([]domain.Agent, error) {
	return s.store.AgentsByProject(ctx, projectID)
}

// UpdateGrants replaces the scopes and the capabilities of an agent.
func (s *Service) UpdateGrants(ctx context.Context, agentID domain.AgentID,
	scopes []domain.Scope, capabilities []domain.Capability) (domain.Agent, error) {

	for _, scope := range scopes {
		if !scope.Valid() {
			return domain.Agent{}, domain.NewError(domain.CodeInvalidRequest,
				"unknown scope %q", scope)
		}
	}
	for _, capability := range capabilities {
		if !capability.Valid() {
			return domain.Agent{}, domain.NewError(domain.CodeInvalidRequest,
				"unknown capability %q", capability)
		}
	}
	return s.store.UpdateGrants(ctx, agentID, scopes, capabilities)
}

// nowUTC returns the current time in UTC.
func nowUTC() time.Time {
	return time.Now().UTC()
}
