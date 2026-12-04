// Package locks implements the workspace and exclusive resource lock
// manager.
//
// The manager is the only place that creates and releases locks. It is
// transaction scoped: the caller passes the transaction of the claim or of
// the terminal transition, so a lock and the state change that depends on it
// are committed or rolled back together.
//
// The compatibility check is serialized per workspace key with a transaction
// scoped advisory lock. A partial unique index on the write locks alone is
// not enough: it does not prevent the read/write race (SPEC §15 WS-003).
// Transaction scoped advisory locks are released at the end of the
// transaction and are never held between HTTP requests (SPEC §16 RES-004).
package locks

import (
	"context"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Manager is the lock manager.
type Manager struct {
	pool *pgxpool.Pool
}

// NewManager creates a lock manager.
func NewManager(pool *pgxpool.Pool) *Manager {
	return &Manager{pool: pool}
}

// AcquireRequest describes the locks a run needs.
type AcquireRequest struct {
	// RunID is the owner of the locks.
	RunID domain.RunID
	// TaskID is the task the run belongs to.
	TaskID domain.TaskID
	// HostID identifies the machine of a workspace binding.
	HostID string
	// WorkspaceID identifies the workspace inside the host.
	WorkspaceID string
	// WorkspaceMode is the lock mode of the workspace.
	WorkspaceMode domain.LockMode
	// Resources are the exclusive resources of the task.
	Resources []string
}

// Acquire creates the locks of a run.
//
// The workspace lock is acquired before the resource locks, and the resource
// locks are acquired in the lexicographic order of their names (SPEC §16
// RES-003). The whole acquisition is serialized per key, so two runs of
// different tasks cannot both hold incompatible locks of the same workspace.
func (m *Manager) Acquire(ctx context.Context, tx pgx.Tx, req AcquireRequest) error {
	if req.WorkspaceMode != "" {
		if err := m.acquireWorkspace(ctx, tx, req); err != nil {
			return err
		}
	}
	return m.acquireResources(ctx, tx, req)
}

// acquireWorkspace takes the workspace lock of a run.
func (m *Manager) acquireWorkspace(ctx context.Context, tx pgx.Tx,
	req AcquireRequest) error {

	if req.HostID == "" || req.WorkspaceID == "" {
		return domain.NewError(domain.CodeWorkspaceRequired,
			"a workspace binding requires host_id and workspace_id")
	}
	if req.WorkspaceMode != domain.LockModeRead && req.WorkspaceMode != domain.LockModeWrite {
		return domain.NewError(domain.CodeInvalidRequest,
			"unknown workspace lock mode %q", req.WorkspaceMode)
	}

	key := workspaceKey(req.HostID, req.WorkspaceID)
	if err := lockKey(ctx, tx, key, seedWorkspace); err != nil {
		return err
	}

	var conflictingRun *domain.RunID
	var conflictingMode domain.LockMode
	err := tx.QueryRow(ctx,
		`SELECT run_id, mode FROM workspace_locks
		 WHERE host_id = $1 AND workspace_id = $2 AND released_at IS NULL
		   AND run_id <> $3
		 ORDER BY acquired_at, id
		 LIMIT 1`,
		req.HostID, req.WorkspaceID, req.RunID).Scan(&conflictingRun, &conflictingMode)
	if err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("locks: read workspace locks: %w", err)
	}

	if err == nil {
		if req.WorkspaceMode == domain.LockModeWrite || conflictingMode == domain.LockModeWrite {
			return domain.NewError(domain.CodeWorkspaceBusy,
				"workspace %s/%s is locked by run %s in %s mode",
				req.HostID, req.WorkspaceID, *conflictingRun, conflictingMode).
				WithDetail("host_id", req.HostID).
				WithDetail("workspace_id", req.WorkspaceID).
				WithDetail("conflicting_run_id", string(*conflictingRun)).
				WithDetail("conflicting_mode", string(conflictingMode))
		}
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO workspace_locks (host_id, workspace_id, run_id, mode)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT DO NOTHING`,
		req.HostID, req.WorkspaceID, req.RunID, string(req.WorkspaceMode)); err != nil {
		return fmt.Errorf("locks: insert workspace lock: %w", err)
	}
	return nil
}

// acquireResources takes the exclusive resource locks of a run.
//
// The resources are sorted, so two runs that need the same set of resources
// always take them in the same order and cannot deadlock each other.
func (m *Manager) acquireResources(ctx context.Context, tx pgx.Tx,
	req AcquireRequest) error {

	resources := uniqueSorted(req.Resources)
	for _, resource := range resources {
		if err := lockKey(ctx, tx, resourceKey(resource), seedResource); err != nil {
			return err
		}

		var owner *domain.RunID
		err := tx.QueryRow(ctx,
			`SELECT run_id FROM resource_locks
			 WHERE resource = $1 AND released_at IS NULL
			 ORDER BY acquired_at, id
			 LIMIT 1`, resource).Scan(&owner)
		if err != nil && err != pgx.ErrNoRows {
			return fmt.Errorf("locks: read resource locks: %w", err)
		}
		if err == nil {
			return domain.NewError(domain.CodeResourceBusy,
				"resource %q is locked by run %s", resource, *owner).
				WithDetail("resource", resource).
				WithDetail("conflicting_run_id", string(*owner))
		}

		if _, err := tx.Exec(ctx,
			`INSERT INTO resource_locks (resource, run_id, task_id)
			 VALUES ($1, $2, $3)`, resource, req.RunID, req.TaskID); err != nil {
			return fmt.Errorf("locks: insert resource lock: %w", err)
		}
	}
	return nil
}

// ReleaseRun releases every lock of a run.
//
// The release is idempotent: a run without locks is not an error. The locks
// are released in the same transaction as the terminal transition of the run
// (SPEC §15 WS-003, SPEC §16 RES-006).
func (m *Manager) ReleaseRun(ctx context.Context, tx pgx.Tx, runID domain.RunID) error {
	if _, err := tx.Exec(ctx,
		`UPDATE workspace_locks SET released_at = now()
		 WHERE run_id = $1 AND released_at IS NULL`, runID); err != nil {
		return fmt.Errorf("locks: release workspace locks: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE resource_locks SET released_at = now()
		 WHERE run_id = $1 AND released_at IS NULL`, runID); err != nil {
		return fmt.Errorf("locks: release resource locks: %w", err)
	}
	return nil
}

// Conflicts describes the locks that would block a request.
type Conflicts struct {
	// BusyWorkspace is the workspace key that is busy.
	BusyWorkspace string
	// BusyResources are the resources that are busy.
	BusyResources []string
}

// Check reports the conflicts of a request without taking the locks.
func (m *Manager) Check(ctx context.Context, tx pgx.Tx, req AcquireRequest) (Conflicts, error) {
	conflicts := Conflicts{}

	if req.WorkspaceMode != "" && req.HostID != "" && req.WorkspaceID != "" {
		var conflictingRun *domain.RunID
		var conflictingMode domain.LockMode
		err := tx.QueryRow(ctx,
			`SELECT run_id, mode FROM workspace_locks
			 WHERE host_id = $1 AND workspace_id = $2 AND released_at IS NULL
			   AND run_id <> $3
			 ORDER BY acquired_at, id
			 LIMIT 1`,
			req.HostID, req.WorkspaceID, req.RunID).Scan(&conflictingRun, &conflictingMode)
		if err != nil && err != pgx.ErrNoRows {
			return Conflicts{}, fmt.Errorf("locks: read workspace locks: %w", err)
		}
		if err == nil {
			if req.WorkspaceMode == domain.LockModeWrite || conflictingMode == domain.LockModeWrite {
				conflicts.BusyWorkspace = req.HostID + "/" + req.WorkspaceID
			}
		}
	}

	for _, resource := range uniqueSorted(req.Resources) {
		var owner *domain.RunID
		err := tx.QueryRow(ctx,
			`SELECT run_id FROM resource_locks
			 WHERE resource = $1 AND released_at IS NULL LIMIT 1`, resource).Scan(&owner)
		if err != nil && err != pgx.ErrNoRows {
			return Conflicts{}, fmt.Errorf("locks: read resource locks: %w", err)
		}
		if err == nil {
			conflicts.BusyResources = append(conflicts.BusyResources, resource)
		}
	}

	return conflicts, nil
}

// WorkspaceLocks returns the active workspace locks of a run.
func (m *Manager) WorkspaceLocks(ctx context.Context, runID domain.RunID) ([]domain.WorkspaceBinding, error) {
	rows, err := m.pool.Query(ctx,
		`SELECT host_id, workspace_id FROM workspace_locks
		 WHERE run_id = $1 AND released_at IS NULL
		 ORDER BY host_id, workspace_id`, runID)
	if err != nil {
		return nil, fmt.Errorf("locks: workspace locks: %w", err)
	}
	defer rows.Close()

	bindings := make([]domain.WorkspaceBinding, 0)
	for rows.Next() {
		var binding domain.WorkspaceBinding
		if err := rows.Scan(&binding.HostID, &binding.WorkspaceID); err != nil {
			return nil, fmt.Errorf("locks: scan workspace lock: %w", err)
		}
		bindings = append(bindings, binding)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("locks: iterate workspace locks: %w", err)
	}
	return bindings, nil
}

// lockKey takes a transaction scoped advisory lock.
//
// The advisory lock is released automatically when the transaction ends, so
// no lock outlives the request.
func lockKey(ctx context.Context, tx pgx.Tx, key string, seed int64) error {
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, $2))`, key, seed); err != nil {
		return fmt.Errorf("locks: lock key: %w", err)
	}
	return nil
}

// Seeds of the advisory lock key spaces.
const (
	seedWorkspace int64 = 1
	seedResource  int64 = 2
)

// workspaceKey builds the advisory key of a workspace binding.
func workspaceKey(hostID, workspaceID string) string {
	return "workspace:" + hostID + ":" + workspaceID
}

// resourceKey builds the advisory key of an exclusive resource.
func resourceKey(resource string) string {
	return "resource:" + resource
}

// uniqueSorted returns the sorted unique values of the list.
func uniqueSorted(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
