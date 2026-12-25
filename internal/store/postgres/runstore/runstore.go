// Package runstore implements the run persistence on PostgreSQL.
//
// A run captures an immutable snapshot of the task revision it was started
// from. The snapshot never changes afterwards, even when the task is
// updated (SPEC §10, ACC-011).
package runstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Repository is the run persistence.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates a run repository on the given pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Create stores a new run with its immutable task snapshot.
//
// The snapshot is written once and never updated. The attempt number and the
// fencing token are provided by the caller: they are derived from the task
// row inside the claim transaction.
func (r *Repository) Create(ctx context.Context, tx pgx.Tx, run domain.Run) (domain.Run, error) {
	snapshot, err := json.Marshal(run.TaskSnapshot)
	if err != nil {
		return domain.Run{}, fmt.Errorf("runstore: encode task snapshot: %w", err)
	}
	result, err := json.Marshal(run.Result)
	if err != nil {
		return domain.Run{}, fmt.Errorf("runstore: encode result: %w", err)
	}
	runError, err := json.Marshal(run.Error)
	if err != nil {
		return domain.Run{}, fmt.Errorf("runstore: encode error: %w", err)
	}

	row := tx.QueryRow(ctx,
		`INSERT INTO task_runs (
			id, task_id, task_revision, task_snapshot, agent_id, client_instance_id,
			attempt, fencing_token, status, lease_expires_at, workspace_host_id,
			workspace_id, continuation_of, review_id, verification_level, result, error,
			task_lifecycle_revision)
		 VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), $7, $8, $9, $10, NULLIF($11, ''),
			NULLIF($12, ''), $13, $14, $15, $16, $17, $18)
		 RETURNING `+runColumns,
		run.ID, run.TaskID, run.TaskRevision, snapshot, run.AgentID, run.ClientInstanceID,
		run.Attempt, int64(run.FencingToken), string(run.Status), run.LeaseExpiresAt,
		workspaceHost(run), workspaceID(run), run.ContinuationOf, run.ReviewID,
		string(run.VerificationLevel), result, runError, run.TaskLifecycleRevision)

	return scanRun(row)
}

// Get returns the run with the given identifier.
func (r *Repository) Get(ctx context.Context, id domain.RunID) (domain.Run, error) {
	return scanRun(r.pool.QueryRow(ctx,
		`SELECT `+runColumns+` FROM task_runs WHERE id = $1`, id))
}

// GetTx returns the run with the given identifier inside an open
// transaction.
//
// A service must never read through the pool while it holds a transaction:
// the pool could be exhausted by the waiting transactions and the read
// would deadlock with them.
func (r *Repository) GetTx(ctx context.Context, tx pgx.Tx, id domain.RunID) (domain.Run, error) {
	return scanRun(tx.QueryRow(ctx,
		`SELECT `+runColumns+` FROM task_runs WHERE id = $1`, id))
}

// Lock returns the run with the given identifier and locks its row until the
// end of the transaction.
func (r *Repository) Lock(ctx context.Context, tx pgx.Tx, id domain.RunID) (domain.Run, error) {
	return scanRun(tx.QueryRow(ctx,
		`SELECT `+runColumns+` FROM task_runs WHERE id = $1 FOR UPDATE`, id))
}

// ByTask returns the runs of a task, newest first.
//
// The listing is bounded like every other run listing: the read model carries
// the task snapshot of every run.
func (r *Repository) ByTask(ctx context.Context, taskID domain.TaskID) ([]domain.Run, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT `+runColumns+` FROM task_runs WHERE task_id = $1
		 ORDER BY attempt DESC, id DESC LIMIT $2`, taskID, DefaultLimit)
	if err != nil {
		return nil, fmt.Errorf("runstore: runs by task: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.Run, 0)
	for rows.Next() {
		run, err := scanRunRow(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("runstore: iterate runs: %w", err)
	}
	return runs, nil
}

// ActiveByTask returns the active run of a task.
//
// The partial unique index guarantees that there is at most one such run
// (SPEC §10, CLAIM-002).
func (r *Repository) ActiveByTask(ctx context.Context, taskID domain.TaskID) (domain.Run, error) {
	return scanRun(r.pool.QueryRow(ctx,
		`SELECT `+runColumns+` FROM task_runs WHERE task_id = $1 AND status = 'active'`, taskID))
}

// SetStatus writes a new status of a run.
//
// The update only succeeds when the run still is in one of the given
// statuses, so that two concurrent transitions cannot both succeed.
func (r *Repository) SetStatus(ctx context.Context, tx pgx.Tx, id domain.RunID,
	from []domain.RunStatus, to domain.RunStatus, finished bool) (domain.Run, error) {

	values := make([]string, 0, len(from))
	for _, status := range from {
		values = append(values, string(status))
	}

	row := tx.QueryRow(ctx,
		`UPDATE task_runs SET
			status = $3,
			finished_at = CASE WHEN $4 THEN now() ELSE finished_at END
		 WHERE id = $1 AND status = ANY($2::text[])
		 RETURNING `+runColumns,
		id, values, string(to), finished)

	updated, err := scanRun(row)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return domain.Run{}, domain.NewError(domain.CodeInvalidState,
				"run %s is not in one of the expected statuses", id)
		}
		return domain.Run{}, err
	}
	return updated, nil
}

// SetResult stores the result of a run.
//
// The result is written once, together with the terminal status of the run.
func (r *Repository) SetResult(ctx context.Context, tx pgx.Tx, id domain.RunID,
	from []domain.RunStatus, to domain.RunStatus, result *domain.RunResult,
	runError *domain.RunError, salvaged *domain.RunSalvaged) (domain.Run, error) {

	encodedResult, err := json.Marshal(result)
	if err != nil {
		return domain.Run{}, fmt.Errorf("runstore: encode result: %w", err)
	}
	encodedError, err := json.Marshal(runError)
	if err != nil {
		return domain.Run{}, fmt.Errorf("runstore: encode error: %w", err)
	}
	encodedSalvaged, err := json.Marshal(salvaged)
	if err != nil {
		return domain.Run{}, fmt.Errorf("runstore: encode salvaged: %w", err)
	}

	values := make([]string, 0, len(from))
	for _, status := range from {
		values = append(values, string(status))
	}

	row := tx.QueryRow(ctx,
		`UPDATE task_runs SET
			status = $3,
			result = $4,
			error = $5,
			salvaged = $6,
			finished_at = now()
		 WHERE id = $1 AND status = ANY($2::text[])
		 RETURNING `+runColumns,
		id, values, string(to), encodedResult, encodedError, encodedSalvaged)

	updated, err := scanRun(row)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return domain.Run{}, domain.NewError(domain.CodeInvalidState,
				"run %s is not in one of the expected statuses", id)
		}
		return domain.Run{}, err
	}
	return updated, nil
}

// SetLease extends the lease of an active run.
//
// The update only succeeds for an active run, so an expired or already
// finished run can never be resurrected.
func (r *Repository) SetLease(ctx context.Context, tx pgx.Tx, id domain.RunID,
	leaseExpiresAt time.Time) (domain.Run, error) {

	row := tx.QueryRow(ctx,
		`UPDATE task_runs SET lease_expires_at = $2
		 WHERE id = $1 AND status = 'active'
		 RETURNING `+runColumns,
		id, leaseExpiresAt)

	updated, err := scanRun(row)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return domain.Run{}, domain.ErrNoActiveRun
		}
		return domain.Run{}, err
	}
	return updated, nil
}

// SetGitHandoff stores the immutable Git snapshot allocated for a run.
func (r *Repository) SetGitHandoff(ctx context.Context, tx pgx.Tx, id domain.RunID,
	handoff domain.GitHandoff) (domain.Run, error) {

	row := tx.QueryRow(ctx,
		`UPDATE task_runs SET
			git_profile_id = $2,
			source_remote = $3,
			result_remote = $4,
			target_branch = $5,
			result_ref = $6,
			base_commit = $7,
			delivery = $8
		 WHERE id = $1 AND status = 'active'
		 RETURNING `+runColumns,
		id, handoff.GitProfileID, handoff.SourceRemote, handoff.ResultRemote,
		handoff.TargetBranch, handoff.ResultRef, handoff.BaseCommit, handoff.Delivery)

	updated, err := scanRun(row)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return domain.Run{}, domain.ErrNoActiveRun
		}
		return domain.Run{}, err
	}
	return updated, nil
}

// ExpiredActiveRuns returns the active runs whose lease has expired.
//
// The selection uses the database clock, so the result never depends on the
// clock of the caller (SPEC §14 LEASE-001).
func (r *Repository) ExpiredActiveRuns(ctx context.Context, limit int) ([]domain.Run, error) {
	if limit <= 0 {
		limit = DefaultLimit
	}
	rows, err := r.pool.Query(ctx,
		`SELECT `+runColumns+` FROM task_runs
		 WHERE status = 'active' AND lease_expires_at <= now()
		 ORDER BY lease_expires_at ASC LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("runstore: expired active runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.Run, 0)
	for rows.Next() {
		run, err := scanRunRow(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("runstore: iterate expired runs: %w", err)
	}
	return runs, nil
}

// DefaultLimit is the default page size of the run listings.
const DefaultLimit = 100

const runColumns = `id, task_id, task_revision, task_snapshot, agent_id,
	client_instance_id, attempt, fencing_token, status, lease_expires_at,
	workspace_host_id, workspace_id, continuation_of, review_id, verification_level,
	result, error, salvaged, started_at, finished_at,
	git_profile_id, source_remote, result_remote, target_branch, result_ref,
	base_commit, delivery, task_lifecycle_revision`

func scanRun(row pgx.Row) (domain.Run, error) {
	run, err := scanRunRow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Run{}, domain.ErrNotFound
	}
	return run, err
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRunRow(row rowScanner) (domain.Run, error) {
	var (
		run          domain.Run
		snapshot     []byte
		result       []byte
		runError     []byte
		salvaged     []byte
		status       string
		verification string
		clientID     *string
		hostID       *string
		workspace    *string
		delivery     *string
		continuation *string
		reviewID     *string
		profileID    *string
		sourceRemote *string
		resultRemote *string
		targetBranch *string
		resultRef    *string
		baseCommit   *string
		lifecycle    *int64
	)

	err := row.Scan(
		&run.ID, &run.TaskID, &run.TaskRevision, &snapshot, &run.AgentID,
		&clientID, &run.Attempt, &run.FencingToken, &status,
		&run.LeaseExpiresAt, &hostID, &workspace, &continuation, &reviewID,
		&verification, &result, &runError, &salvaged, &run.StartedAt, &run.FinishedAt,
		&profileID, &sourceRemote, &resultRemote,
		&targetBranch, &resultRef, &baseCommit, &delivery, &lifecycle)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Run{}, domain.ErrNotFound
		}
		return domain.Run{}, fmt.Errorf("runstore: scan run: %w", err)
	}

	run.Status = domain.RunStatus(status)
	run.TaskLifecycleRevision = lifecycle
	run.VerificationLevel = domain.VerificationLevel(verification)
	if clientID != nil {
		run.ClientInstanceID = *clientID
	}
	if continuation != nil {
		id := domain.RunID(*continuation)
		run.ContinuationOf = &id
	}
	if reviewID != nil {
		id := domain.ReviewID(*reviewID)
		run.ReviewID = &id
	}

	if len(snapshot) > 0 {
		if err := json.Unmarshal(snapshot, &run.TaskSnapshot); err != nil {
			return domain.Run{}, fmt.Errorf("runstore: decode task snapshot: %w", err)
		}
	}
	if len(result) > 0 && string(result) != "null" {
		var decoded domain.RunResult
		if err := json.Unmarshal(result, &decoded); err != nil {
			return domain.Run{}, fmt.Errorf("runstore: decode result: %w", err)
		}
		run.Result = &decoded
	}
	if len(runError) > 0 && string(runError) != "null" {
		var decoded domain.RunError
		if err := json.Unmarshal(runError, &decoded); err != nil {
			return domain.Run{}, fmt.Errorf("runstore: decode error: %w", err)
		}
		run.Error = &decoded
	}
	if len(salvaged) > 0 && string(salvaged) != "null" {
		var decoded domain.RunSalvaged
		if err := json.Unmarshal(salvaged, &decoded); err != nil {
			return domain.Run{}, fmt.Errorf("runstore: decode salvaged: %w", err)
		}
		run.Salvaged = &decoded
	}
	if hostID != nil && workspace != nil {
		run.Workspace = &domain.WorkspaceBinding{
			HostID:      *hostID,
			WorkspaceID: *workspace,
		}
	}
	if profileID != nil {
		handoff := domain.GitHandoff{
			GitProfileID: domain.GitProfileID(*profileID),
			SourceRemote: derefString(sourceRemote),
			ResultRemote: derefString(resultRemote),
			TargetBranch: derefString(targetBranch),
			ResultRef:    derefString(resultRef),
			BaseCommit:   derefString(baseCommit),
			Delivery:     derefString(delivery),
		}
		run.GitHandoff = &handoff
	}
	return run, nil
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func workspaceHost(run domain.Run) string {
	if run.Workspace == nil {
		return ""
	}
	return run.Workspace.HostID
}

func workspaceID(run domain.Run) string {
	if run.Workspace == nil {
		return ""
	}
	return run.Workspace.WorkspaceID
}
