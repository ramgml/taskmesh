//go:build integration

package migrations_test

import (
	"strings"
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
		"task_comments",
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

// TestCommentsAndStorageBackendMigrations verifies the schema additions of
// migrations 00008 (task_comments) and 00009 (artifacts.storage_backend) on a
// clean database.
func TestCommentsAndStorageBackendMigrations(t *testing.T) {
	h := newSchema(t)

	// 00008: the task_comments columns, index shape and foreign keys.
	commentColumns := map[string]string{
		"id": "uuid", "task_id": "uuid", "author_id": "uuid",
		"run_id": "uuid", "review_id": "uuid", "finding_id": "uuid",
		"body": "text", "created_at": "timestamp with time zone",
	}
	rows, err := h.Query(`SELECT column_name, data_type FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'task_comments'`)
	if err != nil {
		t.Fatalf("read task_comments columns: %v", err)
	}
	gotColumns := map[string]string{}
	for rows.Next() {
		var name, dataType string
		if err := rows.Scan(&name, &dataType); err != nil {
			rows.Close()
			t.Fatalf("scan task_comments column: %v", err)
		}
		gotColumns[name] = dataType
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("task_comments columns: %v", err)
	}
	for name, dataType := range commentColumns {
		if gotColumns[name] != dataType {
			t.Errorf("task_comments.%s type = %q, want %q", name, gotColumns[name], dataType)
		}
	}

	var indexCount int
	if err := h.QueryRow(`SELECT count(*) FROM pg_indexes
		WHERE schemaname = current_schema() AND tablename = 'task_comments'
		  AND indexname IN ('task_comments_task_created_idx',
		    'task_comments_author_created_idx', 'task_comments_run_created_idx',
		    'task_comments_review_created_idx')`).Scan(&indexCount); err != nil {
		t.Fatalf("count task_comments indexes: %v", err)
	}
	if indexCount != 4 {
		t.Fatalf("task_comments index count = %d, want 4", indexCount)
	}

	for _, constraint := range []string{
		"task_comments_body_check",
		"task_comments_finding_review_check",
		"task_comments_finding_fk",
		"task_comments_review_fk",
	} {
		var exists bool
		if err := h.QueryRow(`SELECT EXISTS (
			SELECT 1 FROM pg_constraint c
			JOIN pg_class r ON r.oid = c.conrelid
			JOIN pg_namespace n ON n.oid = c.connamespace
			WHERE n.nspname = current_schema()
			  AND r.relname = 'task_comments' AND c.conname = $1
		)`, constraint).Scan(&exists); err != nil {
			t.Fatalf("check constraint %s: %v", constraint, err)
		}
		if !exists {
			t.Errorf("constraint %s is missing", constraint)
		}
	}

	// 00009: storage_backend defaults existing and new rows to filesystem and
	// rejects unknown backends.
	var dataType, isNullable, defaultValue string
	if err := h.QueryRow(`SELECT data_type, is_nullable, column_default
		FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'artifacts'
		  AND column_name = 'storage_backend'`).Scan(&dataType, &isNullable, &defaultValue); err != nil {
		t.Fatalf("read artifacts.storage_backend: %v", err)
	}
	if dataType != "text" || isNullable != "NO" || defaultValue != "'filesystem'::text" {
		t.Fatalf("storage_backend = type %s nullable %s default %s", dataType, isNullable, defaultValue)
	}

	var constraintDef string
	if err := h.QueryRow(`SELECT pg_get_constraintdef(c.oid)
		FROM pg_constraint c
		JOIN pg_class r ON r.oid = c.conrelid
		JOIN pg_namespace n ON n.oid = c.connamespace
		WHERE n.nspname = current_schema()
		  AND r.relname = 'artifacts' AND c.conname = 'artifacts_storage_backend_check'`).
		Scan(&constraintDef); err != nil {
		t.Fatalf("read storage_backend constraint: %v", err)
	}
	if !strings.Contains(constraintDef, "'filesystem'") || !strings.Contains(constraintDef, "'s3'") {
		t.Fatalf("storage_backend constraint = %s", constraintDef)
	}

	projectID := h.InsertRow("projects", []string{"name"}, []any{"migration-check"})
	agentID := h.InsertRow("agents", []string{"project_id", "name", "token_hash"},
		[]any{projectID, "worker", "hash-" + t.Name()})
	taskID := h.InsertRow("tasks",
		[]string{"project_id", "title", "status", "created_by"},
		[]any{projectID, "task", "running", agentID})
	runID := h.InsertRow("task_runs",
		[]string{"task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at"},
		[]any{taskID, 1, "{}", agentID, 1, 1, "active", time.Now().Add(time.Hour)})

	var backend string
	if err := h.Pool.QueryRow(t.Context(), `INSERT INTO artifacts
		(run_id, project_id, name, size, sha256, state, storage_path)
		VALUES ($1, $2, 'default.txt', 1, 'abc', 'staged', '/tmp/x')
		RETURNING storage_backend`, runID, projectID).Scan(&backend); err != nil {
		t.Fatalf("insert artifact with default backend: %v", err)
	}
	if backend != "filesystem" {
		t.Fatalf("default storage_backend = %q, want filesystem", backend)
	}

	if _, err := h.Pool.Exec(t.Context(), `INSERT INTO artifacts
		(run_id, project_id, name, size, sha256, state, storage_path, storage_backend)
		VALUES ($1, $2, 'bad.txt', 1, 'abc', 'staged', '/tmp/y', 'tape')`,
		runID, projectID); err == nil {
		t.Fatal("unknown storage_backend must be rejected by the check constraint")
	}
}
