// Package maintenance implements the offline maintenance commands of
// TaskMesh.
//
// Maintenance is never part of the correctness of the API: it runs as a
// separate process with access to the database and to the artifact volume. A
// stopped maintenance process only leaves orphans behind; it never affects
// claims, takeovers or the replay of idempotent commands.
//
// The staged cleanup removes the metadata and the content of expired staged
// artifacts whose run is not active. It never removes:
//
//   - idempotency records (replay after a restart and takeover rely on them);
//   - task events (they are the audit log and the cursor source);
//   - finalized artifacts;
//   - artifacts of an active run, even when the lease has expired: only a
//     takeover decides that the run is gone (DECISIONS D7, SPEC LEASE-004);
//   - artifacts of a task in the review status and artifacts referenced by a
//     Git result, because the ownership of such content is not obvious.
//
// A run whose lease expired stays active until a takeover: the maintenance
// process does not use the lease as a liveness signal.
package maintenance

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultBatchSize bounds the work of a single invocation and matches
	// the CLI default of the --limit flag.
	DefaultBatchSize = 50
	// MaxBatchSize is the upper bound accepted from the operator.
	MaxBatchSize = 1000
	// uploadPrefix is the prefix of the temporary files of the storage.
	uploadPrefix = ".upload-"
)

// Config configures the staged artifact cleanup.
type Config struct {
	// Root is the artifact volume. Maintenance removes content only below it.
	Root string
	// TTL is the retention of a staged artifact.
	TTL time.Duration
	// BatchSize bounds the number of artifacts and orphans of one run.
	BatchSize int
	// DryRun prints what would be removed without changing anything.
	DryRun bool
}

// Stats is the outcome of a maintenance run.
//
// In a dry run Deleted and OrphansRemoved count the planned removals; the
// DryRun flag distinguishes the two modes.
type Stats struct {
	// Scanned is the number of expired staged artifacts examined.
	Scanned int `json:"scanned"`
	// Deleted is the number of artifact metadata rows removed.
	Deleted int `json:"deleted"`
	// ContentRemoved is the number of content files removed.
	ContentRemoved int `json:"content_removed"`
	// Skipped is the number of candidates kept conservatively.
	Skipped int `json:"skipped"`
	// OrphansRemoved is the number of orphan content files removed.
	OrphansRemoved int `json:"orphans_removed"`
	// BytesFreed is the size of the removed content.
	BytesFreed int64 `json:"bytes_freed"`
	// DryRun reports whether the run changed anything.
	DryRun bool `json:"dry_run"`
}

// Service cleans the staged artifacts of a deployment.
type Service struct {
	pool       *pgxpool.Pool
	root       string
	ttl        time.Duration
	batch      int
	dryRun     bool
	removeFile func(string) error
}

// candidate is an expired staged artifact selected for cleanup.
type candidate struct {
	// id is the artifact identifier.
	id string
	// runID is the owner of the artifact.
	runID string
	// storedPath is the storage path recorded in the database. It is never
	// trusted: the removal path is rebuilt from the identifiers.
	storedPath *string
}

// New creates a maintenance service.
func New(pool *pgxpool.Pool, cfg Config) (*Service, error) {
	if pool == nil {
		return nil, errors.New("maintenance: the database pool must not be nil")
	}
	if strings.TrimSpace(cfg.Root) == "" {
		return nil, errors.New("maintenance: the artifact root must not be empty")
	}
	root, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, fmt.Errorf("maintenance: resolve the artifact root: %w", err)
	}
	if cfg.TTL <= 0 {
		return nil, errors.New("maintenance: the staged TTL must be positive")
	}
	batch := cfg.BatchSize
	if batch <= 0 {
		batch = DefaultBatchSize
	}
	if batch > MaxBatchSize {
		batch = MaxBatchSize
	}
	return &Service{
		pool:       pool,
		root:       filepath.Clean(root),
		ttl:        cfg.TTL,
		batch:      batch,
		dryRun:     cfg.DryRun,
		removeFile: os.Remove,
	}, nil
}

// candidateSelect selects the expired staged artifacts of terminal runs.
//
// The lease is deliberately not part of the predicate: an active run may
// still be taken over and finish its operation, so its artifacts are kept
// even after the lease expires.
const candidateSelect = `
	SELECT a.id::text, a.run_id::text, a.storage_path
	FROM artifacts a
	JOIN task_runs r ON r.id = a.run_id
	JOIN tasks t ON t.id = r.task_id
	WHERE a.state = 'staged'
	  AND a.created_at < now() - make_interval(secs => $1)
	  AND r.status <> 'active'
	  AND t.status <> 'review'
	  AND NOT EXISTS (
		SELECT 1 FROM run_git_results g WHERE g.bundle_artifact_id = a.id)
	ORDER BY a.created_at, a.id
	LIMIT $2`

// Run executes the staged artifact cleanup.
func (s *Service) Run(ctx context.Context) (Stats, error) {
	stats := Stats{DryRun: s.dryRun}
	var errs []error

	if err := s.cleanupArtifacts(ctx, &stats, &errs); err != nil {
		errs = append(errs, err)
	}
	if err := s.cleanupOrphans(ctx, &stats, &errs); err != nil {
		errs = append(errs, err)
	}
	return stats, errors.Join(errs...)
}

// cleanupArtifacts removes the expired staged artifacts of terminal runs.
//
// The metadata is removed before the content. A crash between the two steps
// leaves an orphan content file without metadata; the orphan pass removes it
// later. The reverse order would leave metadata whose content is gone, which
// the API cannot repair.
func (s *Service) cleanupArtifacts(ctx context.Context, stats *Stats, errs *[]error) error {
	if s.dryRun {
		return s.cleanupArtifactsDryRun(ctx, stats, errs)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("maintenance: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, candidateSelect+" FOR UPDATE OF a SKIP LOCKED",
		s.ttl.Seconds(), s.batch)
	if err != nil {
		return fmt.Errorf("maintenance: select staged artifacts: %w", err)
	}
	var candidates []candidate
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.id, &item.runID, &item.storedPath); err != nil {
			rows.Close()
			return fmt.Errorf("maintenance: scan staged artifact: %w", err)
		}
		candidates = append(candidates, item)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("maintenance: read staged artifacts: %w", err)
	}

	// The cursor of the selection is closed before the rows are deleted:
	// the connection of a transaction executes one statement at a time.
	type removal struct {
		id   string
		path string
	}
	var pending []removal
	for _, item := range candidates {
		stats.Scanned++
		keep, remove, err := s.confirmCandidate(ctx, tx, item)
		if err != nil {
			*errs = append(*errs, fmt.Errorf("artifact %s: %w", item.id, err))
			continue
		}
		if keep {
			stats.Skipped++
			continue
		}
		tag, err := tx.Exec(ctx,
			`DELETE FROM artifacts WHERE id = $1 AND state = 'staged'`, item.id)
		if err != nil {
			*errs = append(*errs, fmt.Errorf("artifact %s: delete metadata: %w", item.id, err))
			continue
		}
		if tag.RowsAffected() == 0 {
			stats.Skipped++
			continue
		}
		stats.Deleted++
		if remove != "" {
			pending = append(pending, removal{id: item.id, path: remove})
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("maintenance: commit: %w", err)
	}

	// The content is removed only after the metadata is committed: a failed
	// removal leaves an orphan, never a visible artifact without content.
	for _, item := range pending {
		size, err := s.removeContent(ctx, item.path, item.id)
		if err != nil {
			*errs = append(*errs, fmt.Errorf("remove content %s: %w", item.path, err))
			continue
		}
		stats.ContentRemoved++
		stats.BytesFreed += size
	}
	return nil
}

// cleanupArtifactsDryRun reports the candidates without locking or deleting.
func (s *Service) cleanupArtifactsDryRun(ctx context.Context, stats *Stats, errs *[]error) error {
	rows, err := s.pool.Query(ctx, candidateSelect, s.ttl.Seconds(), s.batch)
	if err != nil {
		return fmt.Errorf("maintenance: select staged artifacts: %w", err)
	}
	defer rows.Close()

	var candidates []candidate
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.id, &item.runID, &item.storedPath); err != nil {
			return fmt.Errorf("maintenance: scan staged artifact: %w", err)
		}
		candidates = append(candidates, item)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("maintenance: read staged artifacts: %w", err)
	}

	for _, item := range candidates {
		stats.Scanned++
		keep, remove, err := s.confirmCandidateDryRun(ctx, item)
		if err != nil {
			*errs = append(*errs, fmt.Errorf("artifact %s: %w", item.id, err))
			continue
		}
		if keep {
			stats.Skipped++
			continue
		}
		stats.Deleted++
		if remove != "" {
			stats.ContentRemoved++
		}
	}
	return nil
}

// confirmCandidate re-checks a locked candidate before its metadata is
// deleted.
//
// It returns keep when the candidate must stay and the validated content path
// to remove after the commit.
func (s *Service) confirmCandidate(ctx context.Context, tx pgx.Tx,
	item candidate) (keep bool, remove string, err error) {

	var expired bool
	var runStatus, taskStatus string
	var referenced bool
	err = tx.QueryRow(ctx, `
		SELECT a.created_at < now() - make_interval(secs => $2),
		       r.status, t.status,
		       EXISTS (SELECT 1 FROM run_git_results g
		               WHERE g.bundle_artifact_id = a.id)
		FROM artifacts a
		JOIN task_runs r ON r.id = a.run_id
		JOIN tasks t ON t.id = r.task_id
		WHERE a.id = $1 AND a.state = 'staged'`,
		item.id, s.ttl.Seconds()).Scan(&expired, &runStatus, &taskStatus, &referenced)
	if errors.Is(err, pgx.ErrNoRows) {
		// The artifact was finalized or deleted after the selection.
		return true, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("re-check: %w", err)
	}
	if !expired || runStatus == "active" || taskStatus == "review" || referenced {
		return true, "", nil
	}
	return s.resolveContent(item)
}

// confirmCandidateDryRun is the read-only variant of confirmCandidate.
func (s *Service) confirmCandidateDryRun(ctx context.Context,
	item candidate) (keep bool, remove string, err error) {

	var expired bool
	var runStatus, taskStatus string
	var referenced bool
	err = s.pool.QueryRow(ctx, `
		SELECT a.created_at < now() - make_interval(secs => $2),
		       r.status, t.status,
		       EXISTS (SELECT 1 FROM run_git_results g
		               WHERE g.bundle_artifact_id = a.id)
		FROM artifacts a
		JOIN task_runs r ON r.id = a.run_id
		JOIN tasks t ON t.id = r.task_id
		WHERE a.id = $1 AND a.state = 'staged'`,
		item.id, s.ttl.Seconds()).Scan(&expired, &runStatus, &taskStatus, &referenced)
	if errors.Is(err, pgx.ErrNoRows) {
		return true, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("re-check: %w", err)
	}
	if !expired || runStatus == "active" || taskStatus == "review" || referenced {
		return true, "", nil
	}
	return s.resolveContent(item)
}

// resolveContent validates the stored path of a candidate.
//
// The path from the database is only compared: the removal path is rebuilt
// from the identifiers below the configured root. A path that does not match
// the scheme of the storage, or that is a symlink, keeps the whole candidate.
func (s *Service) resolveContent(item candidate) (keep bool, remove string, err error) {
	if item.storedPath == nil {
		// The metadata was written but the content never was: removing the
		// row is safe and there is nothing to delete on disk.
		return false, "", nil
	}
	expected, ok := s.expectedPath(item.runID, item.id)
	if !ok || filepath.Clean(*item.storedPath) != expected {
		return true, "", nil
	}

	safe, exists, _, err := s.inspect(expected)
	if err != nil {
		return false, "", err
	}
	if !safe {
		return true, "", nil
	}
	if !exists {
		return false, "", nil
	}
	return false, expected, nil
}

// cleanupOrphans removes the content that has no metadata row.
//
// The pass handles two shapes only: temporary files of an interrupted upload
// (".upload-*") and content named by the run and artifact identifiers. Both
// are older than the TTL, and both are removed only when no artifact row
// refers to the path or to the artifact identifier. Every other file below
// the root is ignored: the artifact volume may hold unrelated data.
func (s *Service) cleanupOrphans(ctx context.Context, stats *Stats, errs *[]error) error {
	now, err := s.databaseNow(ctx)
	if err != nil {
		return err
	}
	cutoff := now.Add(-s.ttl)
	removed := 0

	walkErr := filepath.WalkDir(s.root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			*errs = append(*errs, fmt.Errorf("walk %s: %w", path, walkErr))
			if entry != nil && entry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if removed >= s.batch {
			return fs.SkipAll
		}
		if entry.IsDir() {
			return nil
		}
		// A symlink is never followed and never removed: the cleanup does
		// not trust the shape of the volume.
		if entry.Type()&os.ModeSymlink != 0 || !entry.Type().IsRegular() {
			return nil
		}

		rel, ok := s.relativePath(path)
		if !ok {
			return nil
		}
		artifactID, ok := orphanScheme(rel)
		if !ok {
			return nil
		}

		info, err := entry.Info()
		if err != nil {
			*errs = append(*errs, fmt.Errorf("stat %s: %w", path, err))
			return nil
		}
		if !info.ModTime().Before(cutoff) {
			return nil
		}

		// Re-check immediately before the removal: an upload writes the
		// content before the metadata, so a just stored file is young and
		// never reaches this point, while a metadata row always wins.
		referenced, err := s.referenced(ctx, path, artifactID)
		if err != nil {
			*errs = append(*errs, fmt.Errorf("artifact content %s: %w", path, err))
			return nil
		}
		if referenced {
			return nil
		}

		if s.dryRun {
			removed++
			stats.OrphansRemoved++
			stats.BytesFreed += info.Size()
			return nil
		}
		size, err := s.removeContent(ctx, path, artifactID)
		if err != nil {
			*errs = append(*errs, fmt.Errorf("remove orphan %s: %w", path, err))
			return nil
		}
		removed++
		stats.OrphansRemoved++
		stats.BytesFreed += size
		return nil
	})
	if walkErr != nil {
		return fmt.Errorf("maintenance: walk the artifact root: %w", walkErr)
	}
	return nil
}

// referenced reports whether an artifact row refers to the path or to the
// identifier.
func (s *Service) referenced(ctx context.Context, path, artifactID string) (bool, error) {
	var exists bool
	var err error
	if artifactID == "" {
		err = s.pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM artifacts WHERE storage_path = $1)`,
			path).Scan(&exists)
	} else {
		err = s.pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM artifacts
			 WHERE storage_path = $1 OR id = $2)`,
			path, artifactID).Scan(&exists)
	}
	if err != nil {
		return false, fmt.Errorf("check the metadata: %w", err)
	}
	return exists, nil
}

// removeContent removes a validated content file below the root.
func (s *Service) removeContent(ctx context.Context, path, artifactID string) (int64, error) {
	rel, ok := s.relativePath(path)
	if !ok {
		return 0, errors.New("the path is outside of the artifact root")
	}
	if _, ok := orphanScheme(rel); !ok {
		return 0, errors.New("the path does not match the storage scheme")
	}

	// The check is repeated one last time right before the removal.
	referenced, err := s.referenced(ctx, path, artifactID)
	if err != nil {
		return 0, err
	}
	if referenced {
		return 0, errors.New("the content is still referenced by an artifact")
	}

	safe, exists, size, err := s.inspect(path)
	if err != nil {
		return 0, err
	}
	if !safe {
		return 0, errors.New("the content is not a regular file below the root")
	}
	if !exists {
		return 0, nil
	}
	if err := s.removeFile(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	// An empty directory of the run is removed as well; a non empty one
	// keeps the other artifacts of the run.
	if directory := filepath.Dir(path); directory != s.root {
		_ = os.Remove(directory)
	}
	return size, nil
}

// inspect reports whether the path is a regular file with a regular parent
// directory. It never follows a symlink.
func (s *Service) inspect(path string) (safe, exists bool, size int64, err error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return true, false, 0, nil
	}
	if err != nil {
		return false, false, 0, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return false, true, 0, nil
	}
	parent, err := os.Lstat(filepath.Dir(path))
	if err != nil {
		return false, true, 0, err
	}
	if parent.Mode()&os.ModeSymlink != 0 || !parent.IsDir() {
		return false, true, 0, nil
	}
	return true, true, info.Size(), nil
}

// expectedPath rebuilds the content path of an artifact from its
// identifiers.
func (s *Service) expectedPath(runID, artifactID string) (string, bool) {
	if !isUUID(runID) || !isUUID(artifactID) {
		return "", false
	}
	return filepath.Join(s.root, runID, artifactID), true
}

// relativePath returns the path relative to the artifact root.
func (s *Service) relativePath(path string) (string, bool) {
	clean := filepath.Clean(path)
	if clean == s.root {
		return "", false
	}
	rel, err := filepath.Rel(s.root, clean)
	if err != nil || rel == "." || rel == ".." ||
		filepath.IsAbs(rel) || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", false
	}
	return rel, true
}

// orphanScheme recognizes the two content shapes of the storage:
// "<run>/<artifact>" and "<run>/.upload-*".
func orphanScheme(rel string) (artifactID string, ok bool) {
	parts := strings.Split(rel, string(os.PathSeparator))
	if len(parts) != 2 {
		return "", false
	}
	if !isUUID(parts[0]) {
		return "", false
	}
	if strings.HasPrefix(parts[1], uploadPrefix) && len(parts[1]) > len(uploadPrefix) {
		return "", true
	}
	if !isUUID(parts[1]) {
		return "", false
	}
	return parts[1], true
}

// isUUID reports whether the value is a UUID.
func isUUID(value string) bool {
	_, err := uuid.Parse(value)
	return err == nil
}

// databaseNow returns the database time: the process clock is not the
// source of truth of the retention.
func (s *Service) databaseNow(ctx context.Context) (time.Time, error) {
	var now time.Time
	if err := s.pool.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("maintenance: read the database time: %w", err)
	}
	return now, nil
}
