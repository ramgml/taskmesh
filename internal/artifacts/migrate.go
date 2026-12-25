package artifacts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// MigrationOptions controls MigrateArtifacts.
type MigrationOptions struct {
	// FromBackend is the backend of the rows to migrate ("filesystem"/"s3").
	FromBackend string
	// ToBackend is the destination backend.
	ToBackend string
	// DryRun verifies the sources and reports the plan without writing
	// objects or updating rows.
	DryRun bool
	// Continue continues after a failed artifact instead of stopping.
	// Without it the first failure aborts the run.
	Continue bool
	// Manifest receives one JSON object per artifact (no content, no
	// credentials). It may be nil.
	Manifest io.Writer
}

// MigrationStats is the outcome of a migration run.
type MigrationStats struct {
	Scanned int `json:"scanned"`
	// Copied is the number of objects written to the destination (planned
	// in a dry run).
	Copied int `json:"copied"`
	// Reused is the number of already present, verified destination
	// objects whose row still needed the conditional update.
	Reused int `json:"reused"`
	// Skipped is the number of rows without a stored reference.
	Skipped int  `json:"skipped"`
	Failed  int  `json:"failed"`
	DryRun  bool `json:"dry_run"`
}

// manifestEntry is one line of the migration manifest.
type manifestEntry struct {
	ArtifactID  string `json:"artifact_id"`
	FromBackend string `json:"from_backend"`
	ToBackend   string `json:"to_backend"`
	FromRef     string `json:"from_ref"`
	ToRef       string `json:"to_ref"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	Result      string `json:"result"`
}

type migrationRow struct {
	id      domain.ArtifactID
	runID   domain.RunID
	fromRef *string
	size    int64
	sha256  string
}

// MigrateArtifacts copies every artifact of the source backend to the
// destination backend and conditionally repoints its row.
//
// The procedure is the offline cutover of docs/S3_ARTIFACTS_PROPOSAL.md §7:
// the API must be stopped, because there is no dual-write. For each row the
// source content is fully hashed against the database checksum, an already
// present destination object is reused only when a full read-back matches,
// a new object is verified by a full read-back after Put (never by Head
// alone), and only then the row is updated under the condition
// id + old backend + old ref + size + sha256. Source content is never
// deleted; rollback is the reverse migration. A rerun after a crash between
// Put and the update reuses the verified object and only repeats the update.
func MigrateArtifacts(ctx context.Context, pool *pgxpool.Pool,
	from Storage, to Storage, opts MigrationOptions) (MigrationStats, error) {

	stats := MigrationStats{DryRun: opts.DryRun}
	if opts.FromBackend != BackendFilesystem && opts.FromBackend != BackendS3 {
		return stats, fmt.Errorf("artifacts: unknown source backend %q", opts.FromBackend)
	}
	if opts.ToBackend != BackendFilesystem && opts.ToBackend != BackendS3 {
		return stats, fmt.Errorf("artifacts: unknown destination backend %q", opts.ToBackend)
	}
	if opts.FromBackend == opts.ToBackend {
		return stats, errors.New("artifacts: migration source and destination must differ")
	}
	if pool == nil || from == nil || to == nil {
		return stats, errors.New("artifacts: migration pool and storages are required")
	}

	rows, err := pool.Query(ctx,
		`SELECT id, run_id, storage_path, size, sha256 FROM artifacts
		 WHERE storage_backend = $1 ORDER BY id`, opts.FromBackend)
	if err != nil {
		return stats, fmt.Errorf("artifacts: list artifacts to migrate: %w", err)
	}
	var items []migrationRow
	for rows.Next() {
		var item migrationRow
		if err := rows.Scan(&item.id, &item.runID, &item.fromRef, &item.size, &item.sha256); err != nil {
			rows.Close()
			return stats, fmt.Errorf("artifacts: scan artifact to migrate: %w", err)
		}
		items = append(items, item)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return stats, fmt.Errorf("artifacts: read artifacts to migrate: %w", err)
	}

	var errs []error
	for _, item := range items {
		stats.Scanned++
		result, err := migrateOne(ctx, pool, from, to, opts, item)
		if err != nil {
			stats.Failed++
			writeManifest(opts.Manifest, manifestEntry{
				ArtifactID: string(item.id), FromBackend: opts.FromBackend,
				ToBackend: opts.ToBackend, FromRef: refValue(item.fromRef),
				Size: item.size, SHA256: item.sha256, Result: "error: " + err.Error(),
			})
			errs = append(errs, fmt.Errorf("artifact %s: %w", item.id, err))
			if !opts.Continue {
				return stats, errors.Join(errs...)
			}
			continue
		}
		switch result {
		case "copied":
			stats.Copied++
		case "reused":
			stats.Reused++
		case "skipped":
			stats.Skipped++
		}
	}
	return stats, errors.Join(errs...)
}

func migrateOne(ctx context.Context, pool *pgxpool.Pool, from, to Storage,
	opts MigrationOptions, item migrationRow) (string, error) {

	if item.fromRef == nil {
		return "skipped", nil
	}
	fromRef := *item.fromRef
	toRef, putKey, err := destinationRef(opts.ToBackend, to, item)
	if err != nil {
		return "", err
	}

	// The source must match the database before anything is uploaded.
	if err := verifyRef(ctx, from, fromRef, item.size, item.sha256); err != nil {
		return "", fmt.Errorf("verify source: %w", err)
	}

	exists, err := objectExists(ctx, to, toRef)
	if err != nil {
		return "", fmt.Errorf("check destination: %w", err)
	}
	result := "copied"
	if exists {
		if err := verifyRef(ctx, to, toRef, item.size, item.sha256); err != nil {
			return "", fmt.Errorf("destination exists but does not match: %w", err)
		}
		result = "reused"
	}

	if opts.DryRun {
		writeManifest(opts.Manifest, manifestEntry{
			ArtifactID: string(item.id), FromBackend: opts.FromBackend,
			ToBackend: opts.ToBackend, FromRef: fromRef, ToRef: toRef,
			Size: item.size, SHA256: item.sha256, Result: "dry_run:" + result,
		})
		if result == "copied" {
			// A dry run reports the planned copy as "copied" only through
			// the manifest; the counter distinguishes the mode via DryRun.
			return "copied", nil
		}
		return result, nil
	}

	if !exists {
		source, err := from.Open(ctx, fromRef)
		if err != nil {
			return "", fmt.Errorf("open source: %w", err)
		}
		writtenRef, writtenSize, putErr := to.Put(ctx, putKey, source)
		_ = source.Close()
		if putErr != nil {
			return "", fmt.Errorf("put destination: %w", putErr)
		}
		if writtenSize != item.size || writtenRef != toRef {
			return "", fmt.Errorf("put destination: unexpected ref/size %q/%d",
				writtenRef, writtenSize)
		}
		// Full read-back verification, independent of the Put report.
		if err := verifyRef(ctx, to, toRef, item.size, item.sha256); err != nil {
			return "", fmt.Errorf("verify destination: %w", err)
		}
	}

	tag, err := pool.Exec(ctx,
		`UPDATE artifacts
		 SET storage_path = $1, storage_backend = $2
		 WHERE id = $3 AND storage_path = $4 AND storage_backend = $5
		   AND sha256 = $6 AND size = $7`,
		toRef, opts.ToBackend, item.id, fromRef, opts.FromBackend,
		item.sha256, item.size)
	if err != nil {
		return "", fmt.Errorf("update row: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return "", errors.New("update row: conditional update matched no row")
	}

	writeManifest(opts.Manifest, manifestEntry{
		ArtifactID: string(item.id), FromBackend: opts.FromBackend,
		ToBackend: opts.ToBackend, FromRef: fromRef, ToRef: toRef,
		Size: item.size, SHA256: item.sha256, Result: result,
	})
	return result, nil
}

// destinationRef returns the destination reference and the key passed to
// the destination Put.
func destinationRef(backend string, to Storage, item migrationRow) (string, string, error) {
	switch backend {
	case BackendS3:
		key, err := S3KeyForArtifact(item.id)
		if err != nil {
			return "", "", err
		}
		return key, key, nil
	case BackendFilesystem:
		local, ok := to.(*LocalStorage)
		if !ok {
			return "", "", errors.New("artifacts: filesystem destination needs a local storage")
		}
		ref := filepath.Join(local.Root(), string(item.runID), string(item.id))
		return ref, storageKey(item.runID, item.id), nil
	default:
		return "", "", fmt.Errorf("artifacts: unknown destination backend %q", backend)
	}
}

func objectExists(ctx context.Context, storage Storage, ref string) (bool, error) {
	if header, ok := storage.(interface {
		Head(context.Context, string) (ObjectHead, error)
	}); ok {
		head, err := header.Head(ctx, ref)
		if err != nil {
			return false, err
		}
		return head.Exists, nil
	}
	body, err := storage.Open(ctx, ref)
	if err != nil {
		return false, nil
	}
	_ = body.Close()
	return true, nil
}

func writeManifest(w io.Writer, entry manifestEntry) {
	if w == nil {
		return
	}
	encoded, err := json.Marshal(entry)
	if err != nil {
		return
	}
	_, _ = w.Write(append(encoded, '\n'))
}

func refValue(ref *string) string {
	if ref == nil {
		return ""
	}
	return *ref
}
