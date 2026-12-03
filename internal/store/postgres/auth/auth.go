// Package postgresauth implements the auth repositories on PostgreSQL.
package postgresauth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Store implements the auth repositories on PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore creates an auth store on the given pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// CreateProject creates a project.
func (s *Store) CreateProject(ctx context.Context, name string) (domain.Project, error) {
	var project domain.Project
	err := s.pool.QueryRow(ctx,
		`INSERT INTO projects (name) VALUES ($1)
		 RETURNING id, name, created_at`, name).
		Scan(&project.ID, &project.Name, &project.CreatedAt)
	if err != nil {
		return domain.Project{}, fmt.Errorf("postgresauth: create project: %w", err)
	}
	return project, nil
}

// ProjectByID returns a project by its identifier.
func (s *Store) ProjectByID(ctx context.Context, id domain.ProjectID) (domain.Project, error) {
	var project domain.Project
	err := s.pool.QueryRow(ctx,
		`SELECT id, name, created_at FROM projects WHERE id = $1`, id).
		Scan(&project.ID, &project.Name, &project.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Project{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Project{}, fmt.Errorf("postgresauth: project by id: %w", err)
	}
	return project, nil
}

// ProjectByName returns a project by its name.
func (s *Store) ProjectByName(ctx context.Context, name string) (domain.Project, error) {
	var project domain.Project
	err := s.pool.QueryRow(ctx,
		`SELECT id, name, created_at FROM projects WHERE name = $1`, name).
		Scan(&project.ID, &project.Name, &project.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Project{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Project{}, fmt.Errorf("postgresauth: project by name: %w", err)
	}
	return project, nil
}

// CreateAgent creates an agent identity with the given token hash.
func (s *Store) CreateAgent(ctx context.Context, agent domain.Agent) (domain.Agent, error) {
	var created domain.Agent
	err := s.pool.QueryRow(ctx,
		`INSERT INTO agents (project_id, name, scopes, capabilities, token_hash)
		 VALUES ($1, $2, COALESCE($3::text[], '{}'::text[]), COALESCE($4::text[], '{}'::text[]), $5)
		 RETURNING id, project_id, name, scopes, capabilities, revoked_at, created_at`,
		agent.ProjectID, agent.Name, scopeStrings(agent.Scopes), capabilityStrings(agent.Capabilities),
		agent.TokenHash).
		Scan(&created.ID, &created.ProjectID, &created.Name, &created.Scopes,
			&created.Capabilities, &created.RevokedAt, &created.CreatedAt)
	if err != nil {
		return domain.Agent{}, fmt.Errorf("postgresauth: create agent: %w", err)
	}
	return created, nil
}

// AgentByID returns an agent by its identifier.
func (s *Store) AgentByID(ctx context.Context, id domain.AgentID) (domain.Agent, error) {
	return s.scanAgent(s.pool.QueryRow(ctx,
		`SELECT id, project_id, name, scopes, capabilities, token_hash, revoked_at, created_at
		 FROM agents WHERE id = $1`, id))
}

// IdentityByTokenHash returns the agent owning the given token hash.
//
// It implements auth.IdentityStore.
func (s *Store) IdentityByTokenHash(ctx context.Context, hash string) (domain.Agent, error) {
	return s.scanAgent(s.pool.QueryRow(ctx,
		`SELECT id, project_id, name, scopes, capabilities, token_hash, revoked_at, created_at
		 FROM agents WHERE token_hash = $1`, hash))
}

func (s *Store) scanAgent(row pgx.Row) (domain.Agent, error) {
	var agent domain.Agent
	err := row.Scan(&agent.ID, &agent.ProjectID, &agent.Name, &agent.Scopes,
		&agent.Capabilities, &agent.TokenHash, &agent.RevokedAt, &agent.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Agent{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Agent{}, fmt.Errorf("postgresauth: scan agent: %w", err)
	}
	return agent, nil
}

// Projects returns every project.
func (s *Store) Projects(ctx context.Context) ([]domain.Project, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, name, created_at FROM projects ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("postgresauth: projects: %w", err)
	}
	defer rows.Close()

	projects := make([]domain.Project, 0)
	for rows.Next() {
		var project domain.Project
		if err := rows.Scan(&project.ID, &project.Name, &project.CreatedAt); err != nil {
			return nil, fmt.Errorf("postgresauth: scan project: %w", err)
		}
		projects = append(projects, project)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgresauth: iterate projects: %w", err)
	}
	return projects, nil
}

// AgentByName returns the agent of a project with the given name.
func (s *Store) AgentByName(ctx context.Context, projectID domain.ProjectID,
	name string) (domain.Agent, error) {

	agents, err := s.AgentsByProject(ctx, projectID)
	if err != nil {
		return domain.Agent{}, err
	}
	for _, agent := range agents {
		if agent.Name == name {
			return agent, nil
		}
	}
	return domain.Agent{}, domain.ErrNotFound
}

// AgentsByProject returns the agents of a project.
func (s *Store) AgentsByProject(ctx context.Context, projectID domain.ProjectID) ([]domain.Agent, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, project_id, name, scopes, capabilities, token_hash, revoked_at, created_at
		 FROM agents WHERE project_id = $1 ORDER BY name`, projectID)
	if err != nil {
		return nil, fmt.Errorf("postgresauth: agents by project: %w", err)
	}
	defer rows.Close()

	agents := make([]domain.Agent, 0)
	for rows.Next() {
		var agent domain.Agent
		if err := rows.Scan(&agent.ID, &agent.ProjectID, &agent.Name, &agent.Scopes,
			&agent.Capabilities, &agent.TokenHash, &agent.RevokedAt, &agent.CreatedAt); err != nil {
			return nil, fmt.Errorf("postgresauth: scan agent: %w", err)
		}
		agents = append(agents, agent)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgresauth: iterate agents: %w", err)
	}
	return agents, nil
}

// UpdateGrants replaces the scopes and the capabilities of an agent.
func (s *Store) UpdateGrants(ctx context.Context, id domain.AgentID,
	scopes []domain.Scope, capabilities []domain.Capability) (domain.Agent, error) {

	tag, err := s.pool.Exec(ctx,
		`UPDATE agents SET scopes = COALESCE($2::text[], '{}'::text[]),
		                  capabilities = COALESCE($3::text[], '{}'::text[])
		 WHERE id = $1`, id, scopeStrings(scopes), capabilityStrings(capabilities))
	if err != nil {
		return domain.Agent{}, fmt.Errorf("postgresauth: update grants: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.Agent{}, domain.ErrNotFound
	}
	return s.AgentByID(ctx, id)
}

// RotateToken replaces the token hash of an agent and returns the new one.
func (s *Store) RotateToken(ctx context.Context, id domain.AgentID, newHash string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE agents SET token_hash = $2, revoked_at = NULL WHERE id = $1`, id, newHash)
	if err != nil {
		return fmt.Errorf("postgresauth: rotate token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// RevokeToken revokes the token of an agent.
func (s *Store) RevokeToken(ctx context.Context, id domain.AgentID, at time.Time) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE agents SET revoked_at = $2 WHERE id = $1 AND revoked_at IS NULL`, id, at)
	if err != nil {
		return fmt.Errorf("postgresauth: revoke token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// CreateGitProfile registers a Git remote profile of a project.
//
// Credentials are never part of the profile payload.
func (s *Store) CreateGitProfile(ctx context.Context, profile domain.GitProfile) (domain.GitProfile, error) {
	if profile.ID == "" {
		profile.ID = domain.NewGitProfileID()
	}
	var created domain.GitProfile
	err := s.pool.QueryRow(ctx,
		`INSERT INTO project_git_profiles
			(id, project_id, name, source_remote, result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8::text[], '{}'::text[]))
		 RETURNING id, project_id, name, source_remote, result_remote, target_branch,
			          result_ref_prefix, allowed_hosts`,
		profile.ID, profile.ProjectID, profile.Name, profile.SourceRemote, profile.ResultRemote,
		profile.TargetBranch, profile.ResultRefPrefix, profile.AllowedHosts).
		Scan(&created.ID, &created.ProjectID, &created.Name, &created.SourceRemote, &created.ResultRemote,
			&created.TargetBranch, &created.ResultRefPrefix, &created.AllowedHosts)
	if err != nil {
		return domain.GitProfile{}, fmt.Errorf("postgresauth: create git profile: %w", err)
	}
	return created, nil
}

// UpdateGitProfile writes the changed fields of a Git remote profile.
//
// The profile of a project keeps its name: the tasks of the project refer to
// it by name, and a task that runs keeps the profile it was started with.
func (s *Store) UpdateGitProfile(ctx context.Context, profile domain.GitProfile) (domain.GitProfile, error) {
	command, err := s.pool.Exec(ctx, `
		UPDATE project_git_profiles
		SET source_remote = $2, result_remote = $3, target_branch = $4,
		    result_ref_prefix = $5, allowed_hosts = $6
		WHERE id = $1`,
		profile.ID, profile.SourceRemote, profile.ResultRemote,
		profile.TargetBranch, profile.ResultRefPrefix, profile.AllowedHosts)
	if err != nil {
		return domain.GitProfile{}, fmt.Errorf("postgresauth: update the git profile: %w", err)
	}
	if command.RowsAffected() == 0 {
		return domain.GitProfile{}, domain.ErrNotFound
	}
	return s.GitProfileByID(ctx, profile.ID)
}

// GitProfileByID returns a Git remote profile by its identifier.
func (s *Store) GitProfileByID(ctx context.Context, id domain.GitProfileID) (domain.GitProfile, error) {
	var profile domain.GitProfile
	err := s.pool.QueryRow(ctx,
		`SELECT id, project_id, name, source_remote, result_remote, target_branch,
		        result_ref_prefix, allowed_hosts
		 FROM project_git_profiles WHERE id = $1`, id).
		Scan(&profile.ID, &profile.ProjectID, &profile.Name, &profile.SourceRemote, &profile.ResultRemote,
			&profile.TargetBranch, &profile.ResultRefPrefix, &profile.AllowedHosts)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.GitProfile{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.GitProfile{}, fmt.Errorf("postgresauth: git profile by id: %w", err)
	}
	return profile, nil
}

// GitProfilesByProjectTx returns the Git remote profiles of a project inside
// an open transaction.
func (s *Store) GitProfilesByProjectTx(ctx context.Context, tx pgx.Tx,
	projectID domain.ProjectID) ([]domain.GitProfile, error) {
	rows, err := tx.Query(ctx,
		`SELECT id, project_id, name, source_remote, result_remote, target_branch,
		        result_ref_prefix, allowed_hosts
		 FROM project_git_profiles WHERE project_id = $1 ORDER BY name`, projectID)
	if err != nil {
		return nil, fmt.Errorf("postgresauth: git profiles: %w", err)
	}
	defer rows.Close()

	profiles := make([]domain.GitProfile, 0)
	for rows.Next() {
		var profile domain.GitProfile
		if err := rows.Scan(&profile.ID, &profile.ProjectID, &profile.Name,
			&profile.SourceRemote, &profile.ResultRemote, &profile.TargetBranch,
			&profile.ResultRefPrefix, &profile.AllowedHosts); err != nil {
			return nil, fmt.Errorf("postgresauth: scan git profile: %w", err)
		}
		profiles = append(profiles, profile)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgresauth: iterate git profiles: %w", err)
	}
	return profiles, nil
}

// GitProfilesByProject returns the Git remote profiles of a project.
func (s *Store) GitProfilesByProject(ctx context.Context, projectID domain.ProjectID) ([]domain.GitProfile, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, project_id, name, source_remote, result_remote, target_branch,
		        result_ref_prefix, allowed_hosts
		 FROM project_git_profiles WHERE project_id = $1 ORDER BY id`, projectID)
	if err != nil {
		return nil, fmt.Errorf("postgresauth: git profiles by project: %w", err)
	}
	defer rows.Close()

	profiles := make([]domain.GitProfile, 0)
	for rows.Next() {
		var profile domain.GitProfile
		if err := rows.Scan(&profile.ID, &profile.ProjectID, &profile.Name, &profile.SourceRemote,
			&profile.ResultRemote, &profile.TargetBranch, &profile.ResultRefPrefix,
			&profile.AllowedHosts); err != nil {
			return nil, fmt.Errorf("postgresauth: scan git profile: %w", err)
		}
		profiles = append(profiles, profile)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgresauth: iterate git profiles: %w", err)
	}
	return profiles, nil
}

func scopeStrings(scopes []domain.Scope) []string {
	out := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		out = append(out, string(scope))
	}
	return out
}

func capabilityStrings(capabilities []domain.Capability) []string {
	out := make([]string, 0, len(capabilities))
	for _, capability := range capabilities {
		out = append(out, string(capability))
	}
	return out
}
