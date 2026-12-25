//go:build integration

package migrations_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// observerViewColumns is the stable read contract of OBS-012: the views must
// expose exactly these columns and nothing else.
var observerViewColumns = map[string][]string{
	"observer_project_metadata": {"id", "name"},
	"observer_task_metadata":    {"id", "project_id", "title", "status", "revision", "content_revision", "updated_at", "current_run_id", "base_commit", "review_policy"},
	"observer_run_metadata":     {"id", "task_id", "run_task_revision", "run_content_revision", "attempt", "status", "started_at", "finished_at"},
	"observer_run_git_metadata": {"run_id", "base_commit", "head_commit", "result_ref", "git_profile_id"},
	"observer_event_metadata":   {"source_cursor", "task_id", "run_id", "type", "resulting_status", "created_at"},
}

const (
	observerRole         = "taskmesh_observer"
	observerMigratorRole = "taskmesh_observer_migrator"
)

// TestObserverViewsMatchContract verifies that every view of the observer read
// contract exists and exposes exactly the agreed columns.
func TestObserverViewsMatchContract(t *testing.T) {
	h := newSchema(t)

	for view, want := range observerViewColumns {
		var tableType string
		err := h.QueryRow(`SELECT table_type FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name = $1`, view).Scan(&tableType)
		if err != nil {
			t.Fatalf("view %s: %v", view, err)
		}
		if tableType != "VIEW" {
			t.Fatalf("%s: expected a view, got %q", view, tableType)
		}

		rows, err := h.Query(`SELECT column_name FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = $1`, view)
		if err != nil {
			t.Fatalf("columns of %s: %v", view, err)
		}
		var got []string
		for rows.Next() {
			var column string
			if err := rows.Scan(&column); err != nil {
				rows.Close()
				t.Fatalf("scan column of %s: %v", view, err)
			}
			got = append(got, column)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("columns of %s: %v", view, err)
		}

		sort.Strings(got)
		expected := append([]string(nil), want...)
		sort.Strings(expected)
		if strings.Join(got, ",") != strings.Join(expected, ",") {
			t.Errorf("%s columns = %v, want %v", view, got, expected)
		}
	}

	var dataType, isNullable string
	err := h.QueryRow(`SELECT data_type, is_nullable FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'observer_event_metadata'
		  AND column_name = 'resulting_status'`).Scan(&dataType, &isNullable)
	if err != nil {
		t.Fatalf("resulting_status column: %v", err)
	}
	if dataType != "text" || isNullable != "YES" {
		t.Fatalf("resulting_status = %s nullable=%s, want text nullable", dataType, isNullable)
	}
}

// TestObserverViewsMigrationWithoutRoles verifies that the views migration is
// applied by the harness before any observer role exists, so a normal TaskMesh
// deploy does not depend on the observer deployment (OBS-014).
func TestObserverViewsMigrationWithoutRoles(t *testing.T) {
	h := newSchema(t)

	for view := range observerViewColumns {
		var exists bool
		if err := h.QueryRow(`SELECT EXISTS (
			SELECT 1 FROM information_schema.views
			WHERE table_schema = current_schema() AND table_name = $1
		)`, view).Scan(&exists); err != nil {
			t.Fatalf("check view %s: %v", view, err)
		}
		if !exists {
			t.Errorf("view %s is missing", view)
		}
	}

	// When the roles are absent the migration must not grant anything.
	if roleExists(t, h, observerRole) || roleExists(t, h, observerMigratorRole) {
		t.Logf("observer roles already exist in the cluster; conditional grants may be present")
		return
	}
	var granted bool
	if err := h.QueryRow(`SELECT EXISTS (
		SELECT 1 FROM pg_namespace AS n, aclexplode(n.nspacl) AS acl
		JOIN pg_roles AS r ON r.oid = acl.grantee
		WHERE n.nspname = current_schema() AND r.rolname = $1
	)`, observerRole).Scan(&granted); err != nil {
		t.Fatalf("read schema ACL: %v", err)
	}
	if granted {
		t.Fatal("migration must not grant schema usage when the observer role does not exist")
	}
}

// TestObserverViewsExposeMetadataOnly verifies the content contract: the views
// return metadata, and no free text of a task, run result, checks or event
// payload is reachable through them (OBS-012a, ACC-OBS-011).
func TestObserverViewsExposeMetadataOnly(t *testing.T) {
	h := newSchema(t)

	const secret = "observer-secret-marker-8f3c1d"

	projectID := h.InsertRow("projects", []string{"name"}, []any{"observer-project"})
	agentID := h.InsertRow("agents", []string{"project_id", "name", "token_hash"},
		[]any{projectID, "observer-agent", "hash-" + t.Name()})
	profileID := h.InsertRow("project_git_profiles",
		[]string{"project_id", "name", "source_remote", "result_remote", "target_branch"},
		[]any{projectID, "observer-profile",
			"https://example.com/source.git", "https://example.com/result.git", "main"})

	taskID := h.InsertRow("tasks",
		[]string{"project_id", "title", "status", "revision", "content_revision", "instructions", "acceptance_criteria", "context", "review_policy", "base_commit"},
		[]any{projectID, "Observer task", "review", 7, 5,
			"instructions " + secret,
			`[{"text":"` + secret + `"}]`,
			`{"note":"` + secret + `"}`,
			"required", "base-sha"})

	runID := h.InsertRow("task_runs",
		[]string{"task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at", "finished_at", "result"},
		[]any{taskID, 3, `{"instructions":"` + secret + `"}`, agentID, 2,
			1, "succeeded", time.Now().Add(time.Hour), time.Now(), `{"summary":"` + secret + `"}`})

	h.Exec(`UPDATE tasks SET current_run_id = $1 WHERE id = $2`, runID, taskID)

	h.InsertRow("run_git_results",
		[]string{"run_id", "git_profile_id", "delivery", "base_commit", "head_commit",
			"result_ref", "target_branch", "checks"},
		[]any{runID, profileID, "remote", "base-sha", "head-sha",
			"refs/heads/taskmesh/result", "main", `[{"name":"` + secret + `","passed":true}]`})

	h.Exec(`INSERT INTO task_events (task_id, run_id, type, data) VALUES ($1, $2, 'task.progress', $3)`,
		taskID, runID, `{"note":"`+secret+`"}`)

	var (
		gotID, gotProject, gotTitle, gotStatus, gotReviewPolicy string
		gotRevision, gotContentRevision                         int64
		gotCurrentRun, gotBaseCommit                            *string
		gotUpdatedAt                                            time.Time
	)
	err := h.QueryRow(`SELECT id::text, project_id::text, title, status, revision, content_revision,
			updated_at, current_run_id::text, base_commit, review_policy
		FROM observer_task_metadata WHERE id = $1`, taskID).Scan(
		&gotID, &gotProject, &gotTitle, &gotStatus, &gotRevision, &gotContentRevision,
		&gotUpdatedAt, &gotCurrentRun, &gotBaseCommit, &gotReviewPolicy)
	if err != nil {
		t.Fatalf("read observer_task_metadata: %v", err)
	}
	if gotID != taskID || gotProject != projectID || gotTitle != "Observer task" ||
		gotStatus != "review" || gotRevision != 7 || gotContentRevision != 5 || gotReviewPolicy != "required" ||
		gotBaseCommit == nil || *gotBaseCommit != "base-sha" ||
		gotCurrentRun == nil || *gotCurrentRun != runID {
		t.Fatalf("observer_task_metadata returned unexpected metadata: %s %s %s %s %d %v %v %v %s",
			gotID, gotProject, gotTitle, gotStatus, gotRevision, gotCurrentRun, gotBaseCommit, gotUpdatedAt, gotReviewPolicy)
	}

	var (
		gotRunID              string
		gotTaskID             string
		gotTaskRevision       int64
		gotRunContentRevision int64
		gotAttempt            int
		gotRunStatus          string
		gotStartedAt          time.Time
		gotFinishedAt         time.Time
	)
	err = h.QueryRow(`SELECT id::text, task_id::text, run_task_revision, attempt, status,
			started_at, finished_at, run_content_revision FROM observer_run_metadata WHERE id = $1`, runID).Scan(
		&gotRunID, &gotTaskID, &gotTaskRevision, &gotAttempt, &gotRunStatus, &gotStartedAt, &gotFinishedAt, &gotRunContentRevision)
	if err != nil {
		t.Fatalf("read observer_run_metadata: %v", err)
	}
	if gotRunID != runID || gotTaskID != taskID || gotTaskRevision != 3 || gotRunContentRevision != 3 || gotAttempt != 2 || gotRunStatus != "succeeded" {
		t.Fatalf("observer_run_metadata returned unexpected metadata: %s %s %d %d %s",
			gotRunID, gotTaskID, gotTaskRevision, gotAttempt, gotRunStatus)
	}

	var (
		gotGitRunID, gotHeadCommit, gotResultRef, gotGitProfile string
		gotGitBaseCommit                                        string
	)
	err = h.QueryRow(`SELECT run_id::text, base_commit, head_commit, result_ref, git_profile_id::text
		FROM observer_run_git_metadata WHERE run_id = $1`, runID).Scan(
		&gotGitRunID, &gotGitBaseCommit, &gotHeadCommit, &gotResultRef, &gotGitProfile)
	if err != nil {
		t.Fatalf("read observer_run_git_metadata: %v", err)
	}
	if gotGitRunID != runID || gotGitBaseCommit != "base-sha" || gotHeadCommit != "head-sha" ||
		gotResultRef != "refs/heads/taskmesh/result" || gotGitProfile != profileID {
		t.Fatalf("observer_run_git_metadata returned unexpected metadata")
	}

	var (
		gotProjectID, gotProjectName string
	)
	if err := h.QueryRow(`SELECT id::text, name FROM observer_project_metadata WHERE id = $1`,
		projectID).Scan(&gotProjectID, &gotProjectName); err != nil {
		t.Fatalf("read observer_project_metadata: %v", err)
	}
	if gotProjectID != projectID || gotProjectName != "observer-project" {
		t.Fatalf("observer_project_metadata returned unexpected metadata")
	}

	var (
		gotTaskIDText, gotRunIDText *string
		gotEventType                string
		gotResultingStatus          *string
		gotCreatedAt                time.Time
		gotSourceCursor             int64
	)
	err = h.QueryRow(`SELECT source_cursor, task_id::text, run_id::text, type, resulting_status, created_at
		FROM observer_event_metadata WHERE task_id = $1`, taskID).Scan(
		&gotSourceCursor, &gotTaskIDText, &gotRunIDText, &gotEventType, &gotResultingStatus, &gotCreatedAt)
	if err != nil {
		t.Fatalf("read observer_event_metadata: %v", err)
	}
	if gotTaskIDText == nil || *gotTaskIDText != taskID || gotRunIDText == nil || *gotRunIDText != runID ||
		gotEventType != "task.progress" || gotResultingStatus != nil {
		t.Fatalf("observer_event_metadata returned unexpected metadata")
	}

	// No view may reveal the secret text stored in task, run and event data.
	for view := range observerViewColumns {
		var payload string
		query := "SELECT coalesce(string_agg(row_to_json(v)::text, ' '), '') FROM " +
			pgx.Identifier{view}.Sanitize() + " AS v"
		if err := h.QueryRow(query).Scan(&payload); err != nil {
			t.Fatalf("scan %s: %v", view, err)
		}
		if strings.Contains(payload, secret) {
			t.Errorf("%s exposes free text of the task, run result or event payload", view)
		}
	}
}

// TestObserverEventResultingStatus verifies the resulting_status computation of
// OBS-012/EVT-001b.
func TestObserverEventResultingStatus(t *testing.T) {
	h := newSchema(t)

	h.Exec(`INSERT INTO task_events (type, data) VALUES
		('task.failed', '{"status":"ready"}'::jsonb),
		('task.failed', '{}'::jsonb),
		('task.failed', '{"status":null}'::jsonb),
		('task.reviewed', '{"status":"done"}'::jsonb),
		('task.completed', '{}'::jsonb)`)

	rows, err := h.Query(`SELECT type, resulting_status FROM observer_event_metadata ORDER BY source_cursor`)
	if err != nil {
		t.Fatalf("read observer_event_metadata: %v", err)
	}
	defer rows.Close()

	var got []string
	for rows.Next() {
		var eventType string
		var resultingStatus *string
		if err := rows.Scan(&eventType, &resultingStatus); err != nil {
			t.Fatalf("scan event: %v", err)
		}
		value := "NULL"
		if resultingStatus != nil {
			value = *resultingStatus
		}
		got = append(got, eventType+"="+value)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read observer_event_metadata: %v", err)
	}

	want := []string{
		"task.failed=ready",
		"task.failed=failed",
		"task.failed=failed", // JSON null status falls back like a missing key
		"task.reviewed=done",
		"task.completed=NULL",
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("resulting_status = %v, want %v", got, want)
	}
}

// TestObserverRolesProvisioning verifies the deploy provisioning step: both
// roles are created, the runtime role gets SELECT only on the five views, has
// no TaskMesh table privileges and no DDL, and a repeated run is idempotent.
func TestObserverRolesProvisioning(t *testing.T) {
	h := newSchema(t)
	trackCreatedRoles(t, h)

	provisionObserverRoles(t, h)
	provisionObserverRoles(t, h) // repeated run must be idempotent

	for _, role := range []string{observerRole, observerMigratorRole} {
		if !roleExists(t, h, role) {
			t.Fatalf("role %s was not created", role)
		}
	}

	for _, role := range []string{observerRole, observerMigratorRole} {
		var canLogin, super, createdb, createrole bool
		if err := h.QueryRow(`SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole
			FROM pg_roles WHERE rolname = $1`, role).Scan(
			&canLogin, &super, &createdb, &createrole); err != nil {
			t.Fatalf("read %s role attributes: %v", role, err)
		}
		if canLogin || super || createdb || createrole {
			t.Fatalf("%s role attributes = login=%t super=%t createdb=%t createrole=%t",
				role, canLogin, super, createdb, createrole)
		}
	}

	var usage bool
	if err := h.QueryRow(`SELECT has_schema_privilege($1, $2, 'USAGE')`,
		observerRole, h.Schema).Scan(&usage); err != nil {
		t.Fatalf("has_schema_privilege: %v", err)
	}
	if !usage {
		t.Fatal("observer role must have USAGE on the schema")
	}

	// The migrator must be able to create the observer schema, the runtime
	// role must not be able to create anything.
	var migratorCreate, observerCreate bool
	if err := h.QueryRow(`SELECT has_database_privilege($1, current_database(), 'CREATE')`,
		observerMigratorRole).Scan(&migratorCreate); err != nil {
		t.Fatalf("has_database_privilege(migrator): %v", err)
	}
	if !migratorCreate {
		t.Error("migrator role must have CREATE on the database")
	}
	if err := h.QueryRow(`SELECT has_database_privilege($1, current_database(), 'CREATE')`,
		observerRole).Scan(&observerCreate); err != nil {
		t.Fatalf("has_database_privilege(observer): %v", err)
	}
	if observerCreate {
		t.Error("runtime observer role must not have CREATE on the database")
	}

	for view := range observerViewColumns {
		var allowed bool
		if err := h.QueryRow(`SELECT has_table_privilege($1, $2, 'SELECT')`,
			observerRole, view).Scan(&allowed); err != nil {
			t.Fatalf("has_table_privilege(%s): %v", view, err)
		}
		if !allowed {
			t.Errorf("observer role must have SELECT on %s", view)
		}

		if err := execAsObserver(t, h, "SELECT count(*) FROM "+pgx.Identifier{view}.Sanitize()); err != nil {
			t.Errorf("observer SELECT on %s failed: %v", view, err)
		}
	}

	// No direct table access to any TaskMesh table. Schema USAGE is granted
	// (checked above), so the 42501 below proves the table privilege is
	// missing rather than the schema.
	for _, table := range []string{
		"projects", "project_git_profiles", "agents", "tasks", "task_dependencies",
		"task_runs", "run_git_results", "task_reviews", "review_findings", "task_comments",
		"workspace_locks", "resource_locks", "task_events", "artifacts",
		"idempotency_records",
	} {
		var allowed bool
		if err := h.QueryRow(`SELECT has_table_privilege($1, $2, 'SELECT')`,
			observerRole, table).Scan(&allowed); err != nil {
			t.Fatalf("has_table_privilege(%s): %v", table, err)
		}
		if allowed {
			t.Errorf("observer role must not have SELECT on table %s", table)
		}

		err := execAsObserver(t, h, "SELECT count(*) FROM "+pgx.Identifier{table}.Sanitize())
		requireSQLState(t, err, "42501")
	}

	// No write access and no DDL.
	statements := []string{
		"INSERT INTO tasks (project_id, title, status) VALUES (gen_random_uuid(), 'x', 'pending')",
		"INSERT INTO task_events (type) VALUES ('task.progress')",
		"UPDATE tasks SET title = title",
		"UPDATE task_events SET type = type",
		"DELETE FROM tasks",
		"DELETE FROM task_events",
		"TRUNCATE tasks",
		"ALTER TABLE tasks ADD COLUMN observer_forbidden_column integer",
		"CREATE TABLE observer_forbidden_table (id integer)",
	}
	for _, statement := range statements {
		requireSQLState(t, execAsObserver(t, h, statement), "42501")
	}

	// The migrator owns the observer schema, not the TaskMesh schema: it must
	// not get DDL on the TaskMesh schema either.
	requireSQLState(t, execAsRole(t, h, observerMigratorRole,
		"CREATE TABLE observer_migrator_forbidden_table (id integer)"), "42501")
}

// TestObserverRoleProvisioningWithoutViews verifies that the provisioning step
// is safe before the TaskMesh views migration has run: roles are created and
// nothing is granted.
func TestObserverRoleProvisioningWithoutViews(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	trackCreatedRoles(t, h)

	provisionObserverRoles(t, h)

	for _, role := range []string{observerRole, observerMigratorRole} {
		if !roleExists(t, h, role) {
			t.Fatalf("role %s was not created", role)
		}
	}

	var usage bool
	if err := h.QueryRow(`SELECT has_schema_privilege($1, current_schema(), 'USAGE')`,
		observerRole).Scan(&usage); err != nil {
		t.Fatalf("has_schema_privilege: %v", err)
	}
	if usage {
		t.Fatal("provisioning without views must not grant schema usage")
	}
}

// TestObserverViewsMigrationGrantsExistingRole verifies the conditional GRANT
// of the migration when the observer role already exists: a deploy that
// provisions roles first must get the view privileges from the migration.
func TestObserverViewsMigrationGrantsExistingRole(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	trackCreatedRoles(t, h)

	provisionObserverRoles(t, h)

	if err := h.Migrate(testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir}); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}

	var usage bool
	if err := h.QueryRow(`SELECT has_schema_privilege($1, current_schema(), 'USAGE')`,
		observerRole).Scan(&usage); err != nil {
		t.Fatalf("has_schema_privilege: %v", err)
	}
	if !usage {
		t.Fatal("migration must grant schema usage to the existing observer role")
	}

	for view := range observerViewColumns {
		var allowed bool
		if err := h.QueryRow(`SELECT has_table_privilege($1, $2, 'SELECT')`,
			observerRole, view).Scan(&allowed); err != nil {
			t.Fatalf("has_table_privilege(%s): %v", view, err)
		}
		if !allowed {
			t.Errorf("migration must grant SELECT on %s to the existing observer role", view)
		}
		if err := execAsObserver(t, h, "SELECT count(*) FROM "+pgx.Identifier{view}.Sanitize()); err != nil {
			t.Errorf("observer SELECT on %s failed: %v", view, err)
		}
	}
}

// provisionObserverRoles runs the deploy provisioning script against the test
// schema through the simple query protocol, exactly as psql would.
func provisionObserverRoles(t *testing.T, h *testkit.Harness) {
	t.Helper()

	script, err := os.ReadFile(filepath.Join("..", "..", "deploy", "observer", "provision_roles.sql"))
	if err != nil {
		t.Fatalf("read provision_roles.sql: %v", err)
	}

	conn, err := h.Pool.Acquire(t.Context())
	if err != nil {
		t.Fatalf("acquire connection: %v", err)
	}
	defer conn.Release()

	if _, err := conn.Conn().PgConn().Exec(t.Context(), string(script)).ReadAll(); err != nil {
		t.Fatalf("run provision_roles.sql: %v", err)
	}
}

// trackCreatedRoles drops only the roles that the test itself created.
func trackCreatedRoles(t *testing.T, h *testkit.Harness) {
	t.Helper()

	preExisting := map[string]bool{
		observerRole:         roleExists(t, h, observerRole),
		observerMigratorRole: roleExists(t, h, observerMigratorRole),
	}

	t.Cleanup(func() {
		ctx := context.Background()
		for _, role := range []string{observerRole, observerMigratorRole} {
			if preExisting[role] {
				continue
			}
			if err := dropCreatedRole(ctx, h, role); err != nil {
				t.Logf("could not drop role %s: %v", role, err)
			}
		}
	})
}

// dropCreatedRole removes a role created by the test.
//
// Grants on the views of this and of concurrently running test packages are
// dependent privileges of a cluster role, so the role cannot be dropped until
// they are revoked. DROP OWNED BY revokes them database wide; it and DROP ROLE
// may both lose a catalog race with the other test packages, so the pair is
// retried.
func dropCreatedRole(ctx context.Context, h *testkit.Harness, role string) error {
	quotedRole := pgx.Identifier{role}.Sanitize()

	var lastErr error
	for attempt := 0; attempt < 40; attempt++ {
		if !roleExistsContext(ctx, h, role) {
			return nil
		}
		_, _ = h.Pool.Exec(ctx, "DROP OWNED BY "+quotedRole)
		// Database privileges live in a shared catalog; DROP OWNED BY does not
		// revoke them.
		database := pgx.Identifier{h.Pool.Config().ConnConfig.Database}.Sanitize()
		_, _ = h.Pool.Exec(ctx, "REVOKE ALL ON DATABASE "+database+" FROM "+quotedRole)
		if _, err := h.Pool.Exec(ctx, "DROP ROLE IF EXISTS "+quotedRole); err == nil {
			return nil
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	return lastErr
}

func roleExists(t *testing.T, h *testkit.Harness, name string) bool {
	t.Helper()
	return roleExistsContext(t.Context(), h, name)
}

func roleExistsContext(ctx context.Context, h *testkit.Harness, name string) bool {
	var exists bool
	if err := h.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, name).Scan(&exists); err != nil {
		return false
	}
	return exists
}

// execAsObserver runs a single statement under the runtime observer role.
// Every expected failure runs in its own transaction because an error aborts
// the transaction.
func execAsObserver(t *testing.T, h *testkit.Harness, statement string) error {
	t.Helper()
	return execAsRole(t, h, observerRole, statement)
}

func execAsRole(t *testing.T, h *testkit.Harness, role, statement string) error {
	t.Helper()

	ctx := t.Context()
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
		t.Fatalf("SET LOCAL ROLE %s: %v", role, err)
	}
	_, err = tx.Exec(ctx, statement)
	return err
}

func requireSQLState(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("statement must fail with SQLSTATE %s, but it succeeded", want)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("expected *pgconn.PgError with SQLSTATE %s, got %T: %v", want, err, err)
	}
	if pgErr.Code != want {
		t.Fatalf("expected SQLSTATE %s, got %s: %v", want, pgErr.Code, err)
	}
}
