//go:build integration

// Package testkit_test verifies the PostgreSQL integration test harness.
//
// The tests require a reachable PostgreSQL instance; they are executed by
// scripts/integration.sh and MUST NOT be silently skipped in a release gate.
package testkit_test

import (
	"embed"
	"sync"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
)

//go:embed testdata/migrations/*.sql
var migrationFS embed.FS

const migrationDir = "testdata/migrations"

func TestHarnessAppliesMigrations(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrationFS, Dir: migrationDir},
	})

	var count int
	if err := h.QueryRow("SELECT count(*) FROM testkit_fixtures").Scan(&count); err != nil {
		t.Fatalf("count fixtures: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected empty fixture table, got %d rows", count)
	}
}

func TestHarnessIsolatesSchemas(t *testing.T) {
	first := testkit.New(t, testkit.Options{})
	second := testkit.New(t, testkit.Options{})

	if first.Schema == second.Schema {
		t.Fatalf("parallel harnesses must use different schemas, both %q", first.Schema)
	}

	first.Exec("CREATE TABLE only_in_first (id int)")
	if _, err := second.Query("SELECT * FROM only_in_first"); err == nil {
		t.Fatal("second harness must not see the table of the first one")
	}
}

func TestHarnessFrozenTime(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	frozen := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	h.FreezeTime(frozen)

	if got := h.DBTime(); !got.Equal(frozen) {
		t.Fatalf("db time = %s, want %s", got, frozen)
	}

	h.AdvanceTime(90 * time.Minute)
	want := frozen.Add(90 * time.Minute)
	if got := h.DBTime(); !got.Equal(want) {
		t.Fatalf("db time after advance = %s, want %s", got, want)
	}
}

func TestHarnessFrozenTimeAffectsDefaults(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrationFS, Dir: migrationDir},
	})

	frozen := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	h.FreezeTime(frozen)

	h.Exec("INSERT INTO testkit_fixtures (name) VALUES ('a')")

	var createdAt time.Time
	if err := h.QueryRow("SELECT created_at FROM testkit_fixtures WHERE name = 'a'").Scan(&createdAt); err != nil {
		t.Fatalf("read created_at: %v", err)
	}
	if !createdAt.Equal(frozen) {
		t.Fatalf("created_at = %s, want %s", createdAt, frozen)
	}
}

func TestHarnessInsertRowAndTruncate(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrationFS, Dir: migrationDir},
	})

	id := h.InsertRow("testkit_fixtures", []string{"name"}, []any{"row"})
	if id == "" {
		t.Fatal("expected non-zero id")
	}

	var count int
	if err := h.QueryRow("SELECT count(*) FROM testkit_fixtures").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1", count)
	}

	h.Truncate("testkit_fixtures")
	if err := h.QueryRow("SELECT count(*) FROM testkit_fixtures").Scan(&count); err != nil {
		t.Fatalf("count after truncate: %v", err)
	}
	if count != 0 {
		t.Fatalf("count after truncate = %d, want 0", count)
	}
}

func TestParallelPackagesDoNotConflict(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h := testkit.New(t, testkit.Options{
				Migrations: testkit.MigrationSource{FS: migrationFS, Dir: migrationDir},
			})
			h.InsertRow("testkit_fixtures", []string{"name"}, []any{"row"})
			var count int
			if err := h.QueryRow("SELECT count(*) FROM testkit_fixtures").Scan(&count); err != nil {
				t.Errorf("count: %v", err)
				return
			}
			if count != 1 {
				t.Errorf("count = %d, want 1", count)
			}
		}()
	}
	wg.Wait()
}
