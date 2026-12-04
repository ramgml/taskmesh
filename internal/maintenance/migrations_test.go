//go:build integration

package maintenance

import (
	"io/fs"
	"testing"
	"testing/fstest"

	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// TestStagedRetentionMigrationAppliesToExistingSchema applies the retention
// migration on top of an already migrated deployment.
func TestStagedRetentionMigrationAppliesToExistingSchema(t *testing.T) {
	baseline, err := fs.ReadFile(migrations.FS, "00001_mvp_schema.sql")
	if err != nil {
		t.Fatalf("read the baseline migration: %v", err)
	}
	baselineFS := fstest.MapFS{
		"00001_mvp_schema.sql": &fstest.MapFile{Data: baseline},
	}

	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: baselineFS},
	})
	if err := h.Migrate(testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir}); err != nil {
		t.Fatalf("apply the retention migration: %v", err)
	}
	assertStagedIndex(t, h)
}

// TestStagedRetentionMigrationAppliesToEmptySchema applies the whole set to
// an empty database.
func TestStagedRetentionMigrationAppliesToEmptySchema(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	assertStagedIndex(t, h)
}

func assertStagedIndex(t *testing.T, h *testkit.Harness) {
	t.Helper()
	var exists bool
	err := h.QueryRow(`SELECT EXISTS (
		SELECT 1 FROM pg_indexes
		WHERE schemaname = current_schema()
		  AND indexname = 'artifacts_staged_created_idx')`).Scan(&exists)
	if err != nil {
		t.Fatalf("read the index: %v", err)
	}
	if !exists {
		t.Fatal("the staged retention index is missing")
	}
}
