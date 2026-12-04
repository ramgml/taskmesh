//go:build integration

package migrations_test

import (
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

func newSchema(t *testing.T) *testkit.Harness {
	t.Helper()
	return testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
}

// TestMigrationsApplyOnEmptyDatabase verifies that the production migration
// set applies cleanly to an empty PostgreSQL instance.
func TestMigrationsApplyOnEmptyDatabase(t *testing.T) {
	newSchema(t)
}

// TestMigrationsAreIdempotentOnRerun verifies that re-applying the
// migration set does not change the schema.
func TestMigrationsAreIdempotentOnRerun(t *testing.T) {
	h := newSchema(t)

	var before int
	if err := h.QueryRow(`SELECT count(*) FROM information_schema.tables
		WHERE table_schema = current_schema()`).Scan(&before); err != nil {
		t.Fatalf("count tables: %v", err)
	}
	if before == 0 {
		t.Fatal("expected the schema to contain tables")
	}

	if err := h.Migrate(testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir}); err != nil {
		t.Fatalf("re-apply migrations: %v", err)
	}

	var after int
	if err := h.QueryRow(`SELECT count(*) FROM information_schema.tables
		WHERE table_schema = current_schema()`).Scan(&after); err != nil {
		t.Fatalf("count tables: %v", err)
	}
	if after != before {
		t.Fatalf("table count changed on re-apply: %d -> %d", before, after)
	}
}

// TestRequiredTablesExist verifies that every entity required by SPEC §22 is
// present.
func TestRequiredTablesExist(t *testing.T) {
	h := newSchema(t)

	required := []string{
		"projects",
		"project_git_profiles",
		"agents",
		"tasks",
		"task_dependencies",
		"task_runs",
		"run_git_results",
		"task_reviews",
		"review_findings",
		"workspace_locks",
		"resource_locks",
		"task_events",
		"artifacts",
		"idempotency_records",
	}

	for _, table := range required {
		var exists bool
		err := h.QueryRow(`SELECT EXISTS (
			SELECT 1 FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name = $1
		)`, table).Scan(&exists)
		if err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if !exists {
			t.Errorf("required table %q is missing", table)
		}
	}
}

// TestSingleActiveRunConstraint verifies that the database itself forbids
// two active runs of the same task.
func TestSingleActiveRunConstraint(t *testing.T) {
	h := newSchema(t)

	projectID := h.InsertRow("projects", []string{"name"}, []any{"p"})
	agentID := h.InsertRow("agents", []string{"project_id", "name", "token_hash"},
		[]any{projectID, "a", "hash-" + t.Name()})
	taskID := h.InsertRow("tasks",
		[]string{"project_id", "title", "status", "created_by"},
		[]any{projectID, "t", "running", agentID})

	insertRun := func(fencing int64) error {
		_, err := h.Pool.Exec(t.Context(), `INSERT INTO task_runs
			(id, task_id, task_revision, task_snapshot, agent_id, attempt, fencing_token,
			 status, lease_expires_at)
			VALUES (gen_random_uuid(), $1, 1, '{}'::jsonb, $2, 1, $3, 'active', now() + interval '1 hour')`,
			taskID, agentID, fencing)
		return err
	}

	if err := insertRun(1); err != nil {
		t.Fatalf("first active run must be accepted: %v", err)
	}
	if err := insertRun(2); err == nil {
		t.Fatal("second active run of the same task must be rejected by the database")
	}
}

// TestSingleActiveResourceLock verifies the exclusivity of resource locks.
func TestSingleActiveResourceLock(t *testing.T) {
	h := newSchema(t)

	projectID := h.InsertRow("projects", []string{"name"}, []any{"p"})
	agentID := h.InsertRow("agents", []string{"project_id", "name", "token_hash"},
		[]any{projectID, "a", "hash-" + t.Name()})
	taskID := h.InsertRow("tasks",
		[]string{"project_id", "title", "status", "created_by"},
		[]any{projectID, "t", "running", agentID})
	runID := h.InsertRow("task_runs",
		[]string{"task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at"},
		[]any{taskID, 1, "{}", agentID, 1, 1, "active", time.Now().Add(time.Hour)})

	insert := func(resource string) error {
		_, err := h.Pool.Exec(t.Context(),
			`INSERT INTO resource_locks (resource, run_id, task_id) VALUES ($1, $2, $3)`,
			resource, runID, taskID)
		return err
	}

	if err := insert("deploy:staging"); err != nil {
		t.Fatalf("first resource lock must be accepted: %v", err)
	}
	if err := insert("deploy:staging"); err == nil {
		t.Fatal("second active lock of the same resource must be rejected")
	}
}

// TestScopedRequestKeyUniqueness verifies the idempotency scope rule.
func TestScopedRequestKeyUniqueness(t *testing.T) {
	h := newSchema(t)

	projectID := h.InsertRow("projects", []string{"name"}, []any{"p"})
	agentA := h.InsertRow("agents", []string{"project_id", "name", "token_hash"},
		[]any{projectID, "a", "hash-a-" + t.Name()})
	agentB := h.InsertRow("agents", []string{"project_id", "name", "token_hash"},
		[]any{projectID, "b", "hash-b-" + t.Name()})

	insert := func(agent any, operation, key string) error {
		_, err := h.Pool.Exec(t.Context(),
			`INSERT INTO idempotency_records (agent_id, operation, request_key, fingerprint)
			 VALUES ($1, $2, $3, 'fp')`, agent, operation, key)
		return err
	}

	if err := insert(agentA, "task.create", "k1"); err != nil {
		t.Fatalf("first record must be accepted: %v", err)
	}
	if err := insert(agentA, "task.create", "k1"); err == nil {
		t.Fatal("duplicate scope must be rejected")
	}
	if err := insert(agentA, "task.update", "k1"); err != nil {
		t.Fatalf("another operation must use another scope: %v", err)
	}
	if err := insert(agentB, "task.create", "k1"); err != nil {
		t.Fatalf("another agent must use another scope: %v", err)
	}
}
