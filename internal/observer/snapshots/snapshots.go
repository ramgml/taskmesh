// Package snapshots materializes versioned, metadata-only snapshots of the
// TaskMesh task state (R4, STORE-020, STORE-021, STORE-022).
//
// A version is created once for one consumer and one filter binding; later
// pages read the same version and never recompute the task list. Versions are
// pruned by age and by a per-consumer retention count.
package snapshots

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/observer/events"
	"github.com/taskmesh/taskmesh/internal/observer/source"
)

// DefaultLimit is the default page limit of a snapshot filter.
const DefaultLimit = 50

// MaximumLimit bounds the page limit of a snapshot filter.
const MaximumLimit = 200

// Errors returned by the binding checks. The API layer maps all of them to
// invalid_request (STORE-022); they stay typed here for callers and tests.
var (
	ErrConsumerNotFound = errors.New("snapshots: consumer not found or disabled")
	ErrVersionNotFound  = errors.New("snapshots: snapshot version not found")
	ErrVersionForbidden = errors.New("snapshots: snapshot version is not accessible to the consumer")
	ErrFilterForbidden  = errors.New("snapshots: filter project is not in the consumer allowlist")
	ErrFilterMismatch   = errors.New("snapshots: filter binding mismatch")
	ErrVersionExpired   = errors.New("snapshots: snapshot version expired")
)

var knownStatuses = map[string]struct{}{
	"pending": {}, "ready": {}, "running": {}, "blocked": {},
	"review": {}, "done": {}, "failed": {}, "cancelled": {},
}

// Filter is the request filter of a snapshot version.
type Filter struct {
	// ProjectID filters by project. Nil means any project.
	ProjectID *uuid.UUID
	// Statuses filters by TaskMesh status. Empty means any status.
	Statuses []string
	// Limit is part of the filter binding (§5.1).
	Limit int
}

// Normalize validates the filter and applies the default limit.
func (f Filter) Normalize() (Filter, error) {
	out := Filter{ProjectID: f.ProjectID, Limit: f.Limit}
	if out.Limit <= 0 {
		out.Limit = DefaultLimit
	}
	if out.Limit > MaximumLimit {
		return Filter{}, fmt.Errorf("snapshots: limit %d exceeds the maximum %d", f.Limit, MaximumLimit)
	}

	statuses := make([]string, 0, len(f.Statuses))
	for _, status := range f.Statuses {
		if _, ok := knownStatuses[status]; !ok {
			return Filter{}, fmt.Errorf("snapshots: unknown task status %q", status)
		}
		statuses = append(statuses, status)
	}
	sort.Strings(statuses)
	out.Statuses = dedupe(statuses)
	return out, nil
}

// Key returns the SHA-256 hash of the canonical filter string
// "project=<uuid|*>;status=<sorted csv|*>;limit=<int>" (§5.1).
func (f Filter) Key() (string, error) {
	normalized, err := f.Normalize()
	if err != nil {
		return "", err
	}
	project := "*"
	if normalized.ProjectID != nil {
		project = normalized.ProjectID.String()
	}
	status := "*"
	if len(normalized.Statuses) > 0 {
		status = strings.Join(normalized.Statuses, ",")
	}
	canonical := fmt.Sprintf("project=%s;status=%s;limit=%d", project, status, normalized.Limit)
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:]), nil
}

// Version is one materialized snapshot version.
type Version struct {
	SnapshotVersion int64
	ConsumerID      string
	FilterKey       string
	CreatedAt       time.Time
	ExpiresAt       time.Time
}

// Item is one metadata-only snapshot row.
type Item struct {
	SnapshotVersion int64
	TaskID          uuid.UUID
	ProjectID       uuid.UUID
	UpdatedAt       time.Time
	Payload         []byte
}

// Position is the (updated_at, task_id) keyset position inside a version.
type Position struct {
	UpdatedAt time.Time
	TaskID    uuid.UUID
}

// EnrichFunc adds canonical event metadata to one materialized row inside the
// version transaction. A false keep omits the row from the version; extra
// overrides same-named base payload keys. version and createdAt identify the
// version being materialized.
type EnrichFunc func(ctx context.Context, tx pgx.Tx, consumerID string,
	version int64, createdAt time.Time, task *source.Task) (extra map[string]any, keep bool, err error)

// Options configures snapshot retention.
type Options struct {
	// TTL is the lifetime of a version. Non-positive means 24 hours.
	TTL time.Duration
	// Retention is the maximum number of live versions per consumer.
	// Non-positive means 8.
	Retention int
	// Schema is the schema holding the TaskMesh views.
	Schema string
	// Now is the clock. Nil means time.Now.
	Now func() time.Time
	// Enrich materializes extra row metadata in the version transaction. Nil
	// stores only the base task state.
	Enrich EnrichFunc
}

// Materializer creates and reads versioned snapshots.
type Materializer struct {
	pool      *pgxpool.Pool
	reader    *source.Reader
	ttl       time.Duration
	retention int
	now       func() time.Time
	enrich    EnrichFunc
}

// New creates a snapshot materializer.
func New(pool *pgxpool.Pool, opts Options) *Materializer {
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	retention := opts.Retention
	if retention <= 0 {
		retention = 8
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Materializer{
		pool:      pool,
		reader:    source.NewReader(opts.Schema),
		ttl:       ttl,
		retention: retention,
		now:       now,
		enrich:    opts.Enrich,
	}
}

// Create materializes a new snapshot version in a REPEATABLE READ transaction
// (STORE-022). The version belongs to the given consumer.
//
// The consumer allowlist is enforced twice (STORE-022): a filter project
// outside the allowlist is refused with ErrFilterForbidden, and an unfiltered
// materialization contains only the tasks of the allowlisted projects.
func (m *Materializer) Create(ctx context.Context, consumerID string, filter Filter) (Version, error) {
	var version Version

	normalized, err := filter.Normalize()
	if err != nil {
		return version, err
	}
	filterKey, err := normalized.Key()
	if err != nil {
		return version, err
	}

	now := m.now().UTC()
	tx, err := m.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return version, fmt.Errorf("snapshots: begin materialization: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	allowlist, err := m.consumerAllowlist(ctx, tx, consumerID)
	if err != nil {
		return version, err
	}
	projects := allowlist
	if normalized.ProjectID != nil {
		if !containsProject(allowlist, *normalized.ProjectID) {
			return version, ErrFilterForbidden
		}
		projects = []string{normalized.ProjectID.String()}
	}

	tasks, err := m.reader.TasksForSnapshot(ctx, tx, projects, normalized.Statuses)
	if err != nil {
		return version, err
	}

	if err := tx.QueryRow(ctx,
		`INSERT INTO observer.observer_snapshots (consumer_id, filter_key, created_at, expires_at)
		 VALUES ($1, $2, $3, $4) RETURNING snapshot_version`,
		consumerID, filterKey, now, now.Add(m.ttl)).Scan(&version.SnapshotVersion); err != nil {
		return version, fmt.Errorf("snapshots: insert version: %w", err)
	}

	for i := range tasks {
		var extra map[string]any
		if m.enrich != nil {
			keep := true
			extra, keep, err = m.enrich(ctx, tx, consumerID, version.SnapshotVersion, now, &tasks[i])
			if err != nil {
				// A task state without a canonical event is skipped, exactly
				// like reconcile skips it; any other error aborts the version.
				if errors.Is(err, events.ErrInvalidState) {
					continue
				}
				return version, err
			}
			if !keep {
				continue
			}
		}
		item, err := snapshotItem(version.SnapshotVersion, &tasks[i], extra)
		if err != nil {
			return version, err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO observer.observer_snapshot_items
				(snapshot_version, task_id, project_id, updated_at, payload)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (snapshot_version, task_id) DO NOTHING`,
			item.SnapshotVersion, item.TaskID, item.ProjectID, item.UpdatedAt, item.Payload); err != nil {
			return version, fmt.Errorf("snapshots: insert item %s: %w", item.TaskID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return version, fmt.Errorf("snapshots: commit version: %w", err)
	}
	version.ConsumerID = consumerID
	version.FilterKey = filterKey
	version.CreatedAt = now
	version.ExpiresAt = now.Add(m.ttl)

	// Retention is housekeeping: a failed prune never invalidates the new
	// version. It is retried on the next materialization.
	_, _ = m.Prune(ctx)
	return version, nil
}

// Check verifies that the version exists, belongs to the consumer, has not
// expired, matches the filter binding and is still covered by the current
// consumer allowlist (STORE-022: the allowlist is checked on every page, not
// only at creation).
func (m *Materializer) Check(ctx context.Context, consumerID string, version int64, filterKey string) (Version, error) {
	var snapshot Version
	var enabled bool
	var allowlist []string
	if err := m.pool.QueryRow(ctx,
		`SELECT s.snapshot_version, s.consumer_id, s.filter_key, s.created_at, s.expires_at,
		        c.enabled AND c.revoked_at IS NULL,
		        array(SELECT unnest(c.project_allowlist)::text)
		 FROM observer.observer_snapshots AS s
		 JOIN observer.observer_consumers AS c ON c.consumer_id = s.consumer_id
		 WHERE s.snapshot_version = $1`,
		version).Scan(&snapshot.SnapshotVersion, &snapshot.ConsumerID, &snapshot.FilterKey,
		&snapshot.CreatedAt, &snapshot.ExpiresAt, &enabled, &allowlist); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Version{}, ErrVersionNotFound
		}
		return Version{}, fmt.Errorf("snapshots: read version: %w", err)
	}
	if snapshot.ConsumerID != consumerID || !enabled {
		return Version{}, ErrVersionForbidden
	}
	if filterKey != "" && snapshot.FilterKey != filterKey {
		return Version{}, ErrFilterMismatch
	}
	if !snapshot.ExpiresAt.After(m.now().UTC()) {
		return Version{}, ErrVersionExpired
	}

	// A project revoked from the allowlist after the version was created
	// revokes access to the whole version, even when no project filter was
	// bound (STORE-022).
	var foreignProject bool
	if err := m.pool.QueryRow(ctx,
		`SELECT EXISTS (
		    SELECT 1 FROM observer.observer_snapshot_items
		    WHERE snapshot_version = $1 AND NOT (project_id::text = ANY($2)))`,
		version, allowlist).Scan(&foreignProject); err != nil {
		return Version{}, fmt.Errorf("snapshots: check the version allowlist: %w", err)
	}
	if foreignProject {
		return Version{}, ErrVersionForbidden
	}
	return snapshot, nil
}

// consumerAllowlist reads the current allowlist of an enabled consumer.
func (m *Materializer) consumerAllowlist(ctx context.Context, q source.Querier,
	consumerID string) ([]string, error) {
	var enabled bool
	var allowlist []string
	if err := q.QueryRow(ctx,
		`SELECT enabled AND revoked_at IS NULL, array(SELECT unnest(project_allowlist)::text)
		 FROM observer.observer_consumers WHERE consumer_id = $1`,
		consumerID).Scan(&enabled, &allowlist); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrConsumerNotFound
		}
		return nil, fmt.Errorf("snapshots: read consumer: %w", err)
	}
	if !enabled {
		return nil, ErrConsumerNotFound
	}
	return allowlist, nil
}

func containsProject(allowlist []string, projectID uuid.UUID) bool {
	value := projectID.String()
	for _, allowed := range allowlist {
		if allowed == value {
			return true
		}
	}
	return false
}

// Page reads one keyset page of a version after the given position.
func (m *Materializer) Page(ctx context.Context, consumerID string, version int64,
	filterKey string, after *Position, limit int) ([]Item, *Position, error) {
	if _, err := m.Check(ctx, consumerID, version, filterKey); err != nil {
		return nil, nil, err
	}
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaximumLimit {
		limit = MaximumLimit
	}

	var afterUpdatedAt time.Time
	afterTaskID := uuid.Nil
	if after != nil {
		afterUpdatedAt = after.UpdatedAt
		afterTaskID = after.TaskID
	}

	rows, err := m.pool.Query(ctx,
		`SELECT snapshot_version, task_id, project_id, updated_at, payload
		 FROM observer.observer_snapshot_items
		 WHERE snapshot_version = $1
		   AND (updated_at > $2 OR (updated_at = $2 AND task_id > $3))
		 ORDER BY updated_at, task_id
		 LIMIT $4`,
		version, afterUpdatedAt, afterTaskID, limit)
	if err != nil {
		return nil, nil, fmt.Errorf("snapshots: read page: %w", err)
	}
	defer rows.Close()

	var items []Item
	for rows.Next() {
		var item Item
		if err := rows.Scan(&item.SnapshotVersion, &item.TaskID, &item.ProjectID,
			&item.UpdatedAt, &item.Payload); err != nil {
			return nil, nil, fmt.Errorf("snapshots: scan page: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("snapshots: read page: %w", err)
	}

	var next *Position
	if len(items) > 0 {
		last := items[len(items)-1]
		next = &Position{UpdatedAt: last.UpdatedAt, TaskID: last.TaskID}
	}
	return items, next, nil
}

// Prune removes expired versions and versions beyond the per-consumer
// retention count. Snapshot items are removed by the foreign key cascade.
func (m *Materializer) Prune(ctx context.Context) (int, error) {
	now := m.now().UTC()
	tag, err := m.pool.Exec(ctx,
		`DELETE FROM observer.observer_snapshots
		 WHERE expires_at <= $1
		    OR snapshot_version IN (
		        SELECT snapshot_version FROM (
		            SELECT snapshot_version,
		                   row_number() OVER (PARTITION BY consumer_id
		                                      ORDER BY snapshot_version DESC) AS position
		            FROM observer.observer_snapshots
		            WHERE expires_at > $1
		        ) AS ranked
		        WHERE ranked.position > $2
		    )`,
		now, m.retention)
	if err != nil {
		return 0, fmt.Errorf("snapshots: prune versions: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func snapshotItem(version int64, task *source.Task, extra map[string]any) (Item, error) {
	// base_commit is deliberately absent: it would come from
	// tasks.base_commit, which EVT-001a forbids as a source of Git metadata.
	fields := map[string]any{
		"task_id":          task.ID.String(),
		"project_id":       task.ProjectID.String(),
		"task_title":       task.Title,
		"status":           task.Status,
		"revision":         task.Revision,
		"content_revision": task.ContentRevision,
		"updated_at":       task.UpdatedAt.UTC().Format(time.RFC3339Nano),
		"current_run_id":   nullableUUID(task.CurrentRunID),
		"review_policy":    task.ReviewPolicy,
	}
	for key, value := range extra {
		fields[key] = value
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return Item{}, fmt.Errorf("snapshots: encode item: %w", err)
	}
	return Item{
		SnapshotVersion: version,
		TaskID:          task.ID,
		ProjectID:       task.ProjectID,
		UpdatedAt:       task.UpdatedAt.UTC(),
		Payload:         payload,
	}, nil
}

func dedupe(values []string) []string {
	if len(values) < 2 {
		return values
	}
	out := values[:1]
	for _, value := range values[1:] {
		if value != out[len(out)-1] {
			out = append(out, value)
		}
	}
	return out
}

func nullableUUID(value *uuid.UUID) any {
	if value == nil {
		return nil
	}
	return value.String()
}
