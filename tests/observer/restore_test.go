//go:build integration

package observer_test

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/observer/reconcile"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

type dumpTool struct {
	container string
	user      string
	password  string
}

func versionMajor(t *testing.T, output string) int {
	t.Helper()
	match := regexp.MustCompile(`PostgreSQL\) ([0-9]+)\.`).FindStringSubmatch(output)
	if len(match) != 2 {
		t.Fatalf("cannot parse PostgreSQL version from %q", output)
	}
	major, err := strconv.Atoi(match[1])
	if err != nil {
		t.Fatalf("parse major from %q: %v", output, err)
	}
	return major
}

func dockerExecArgs(interactive bool, container, password string, command ...string) []string {
	full := []string{"exec"}
	if interactive {
		full = append(full, "-i")
	}
	if password != "" {
		full = append(full, "-e", "PGPASSWORD="+password)
	}
	full = append(full, container)
	full = append(full, command...)
	return full
}

func containerHasDatabase(container, user, password, database string) bool {
	args := dockerExecArgs(false, container, password, "psql",
		"--username="+user, "--dbname="+database, "--no-psqlrc",
		"--tuples-only", "--no-align", "--command=SELECT 1")
	cmd := exec.Command("docker", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return false
	}
	return strings.TrimSpace(stdout.String()) == "1"
}

func findDumpTool(t *testing.T, h *testkit.Harness, database string) dumpTool {
	t.Helper()

	serverMajor := 0
	if err := h.Pool.QueryRow(context.Background(),
		"SELECT current_setting('server_version_num')::int / 10000").Scan(&serverMajor); err != nil {
		t.Fatalf("read the PostgreSQL server version: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(h.DSN)
	if err != nil {
		t.Fatalf("parse the test DSN: %v", err)
	}
	user := cfg.ConnConfig.User
	password := cfg.ConnConfig.Password

	// Prefer the host client when it is at least as new as the server.
	if output, err := exec.Command("pg_dump", "--version").CombinedOutput(); err == nil {
		if versionMajor(t, string(output)) >= serverMajor {
			if _, err := exec.LookPath("pg_restore"); err == nil {
				return dumpTool{user: user, password: password}
			}
		}
	}

	// Otherwise use only the explicitly configured PostgreSQL container.
	container := strings.TrimSpace(os.Getenv("TASKMESH_POSTGRES_CONTAINER"))
	if container == "" {
		t.Fatalf("pg_dump on the host is older than PostgreSQL %d or pg_restore is missing; "+
			"install PostgreSQL %d client tools or set TASKMESH_POSTGRES_CONTAINER to the "+
			"PostgreSQL container with a compatible client", serverMajor, serverMajor)
	}
	args := dockerExecArgs(false, container, password, "pg_dump", "--version")
	output, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("container %s is not usable for pg_dump: %v: %s",
			container, err, strings.TrimSpace(string(output)))
	}
	if major := versionMajor(t, string(output)); major < serverMajor {
		t.Fatalf("pg_dump in container %s is major %d, but PostgreSQL server is major %d; "+
			"use a container with PostgreSQL %d client tools", container, major, serverMajor, serverMajor)
	}
	if _, err := exec.Command("docker", dockerExecArgs(false, container, password,
		"pg_restore", "--version")...).CombinedOutput(); err != nil {
		t.Fatalf("pg_restore is not available in container %s: %v", container, err)
	}
	if !containerHasDatabase(container, user, password, database) {
		t.Fatalf("container %s cannot access test database %s; "+
			"the container must point to the same PostgreSQL instance", container, database)
	}
	return dumpTool{container: container, user: user, password: password}
}

func (tool dumpTool) dump(t *testing.T, database, dsn, path string) {
	t.Helper()
	var cmd *exec.Cmd
	var file *os.File
	if tool.container != "" {
		args := dockerExecArgs(false, tool.container, tool.password,
			"pg_dump", "--format=custom", "--username="+tool.user, "--dbname="+database)
		cmd = exec.Command("docker", args...)
		created, err := os.Create(path)
		if err != nil {
			t.Fatalf("create dump file: %v", err)
		}
		file = created
		cmd.Stdout = file
	} else {
		cmd = exec.Command("pg_dump", "--format=custom", "--file="+path, dsn)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	if file != nil {
		_ = file.Close()
	}
	if runErr != nil {
		t.Fatalf("pg_dump failed: %v: %s", runErr, strings.TrimSpace(stderr.String()))
	}
}

func (tool dumpTool) restore(t *testing.T, database, dsn, path string) {
	t.Helper()
	var cmd *exec.Cmd
	if tool.container != "" {
		args := dockerExecArgs(true, tool.container, tool.password,
			"pg_restore", "--exit-on-error", "--username="+tool.user, "--dbname="+database)
		cmd = exec.Command("docker", args...)
		file, err := os.Open(path)
		if err != nil {
			t.Fatalf("open dump file: %v", err)
		}
		cmd.Stdin = file
		defer file.Close()
	} else {
		cmd = exec.Command("pg_restore", "--exit-on-error", "--dbname="+dsn, path)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("pg_restore failed: %v: %s", err, strings.TrimSpace(stderr.String()))
	}
}

type backupState struct {
	events        int
	eventKeys     int
	cursor        *int64
	pending       int
	delivered     int
	superseded    int
	snapshots     int
	snapshotItems int
	mutations     int
	pendingID     string
	pendingKey    string
}

func loadBackupState(t *testing.T, pool *pgxpool.Pool) backupState {
	t.Helper()
	var state backupState
	ctx := context.Background()
	queries := []struct {
		query string
		dest  *int
	}{
		{`SELECT count(*) FROM observer.observer_events`, &state.events},
		{`SELECT count(DISTINCT event_key) FROM observer.observer_events`, &state.eventKeys},
		{`SELECT count(*) FROM observer.observer_deliveries WHERE status = 'pending'`, &state.pending},
		{`SELECT count(*) FROM observer.observer_deliveries WHERE status = 'delivered'`, &state.delivered},
		{`SELECT count(*) FROM observer.observer_deliveries WHERE superseded_at IS NOT NULL`, &state.superseded},
		{`SELECT count(*) FROM observer.observer_snapshots`, &state.snapshots},
		{`SELECT count(*) FROM observer.observer_snapshot_items`, &state.snapshotItems},
		{`SELECT count(*) FROM observer.observer_delivery_mutations`, &state.mutations},
	}
	for _, query := range queries {
		if err := pool.QueryRow(ctx, query.query).Scan(query.dest); err != nil {
			t.Fatalf("query %q: %v", query.query, err)
		}
	}
	if err := pool.QueryRow(ctx, `SELECT read_cursor FROM observer.observer_state WHERE id = 1`).Scan(&state.cursor); err != nil {
		t.Fatalf("read observer_state: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT d.delivery_id, e.event_key
		FROM observer.observer_deliveries AS d
		JOIN observer.observer_events AS e ON e.event_id = d.event_id
		WHERE d.consumer_id = $1 AND d.status = 'pending' AND d.superseded_at IS NULL
		ORDER BY d.delivery_id LIMIT 1`, "cns_restore_a").
		Scan(&state.pendingID, &state.pendingKey); err != nil {
		t.Fatalf("read the unacked delivery: %v", err)
	}
	return state
}

// TestObserverBackupRestoreAccOBS017 verifies ACC-OBS-017 and RET-005 on a
// real PostgreSQL: a dump of the TaskMesh database includes the observer
// tables, the restore keeps cursors, snapshots, pending/delivered and
// superseded deliveries, roles and grants are provisioned as in the runbook,
// and a repeated poll creates no duplicates by event_key.
func TestObserverBackupRestoreAccOBS017(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()
	projectID := uuid.MustParse(fixtureProject)

	const consumerA = "cns_restore_a"
	const consumerB = "cns_restore_b"
	f.h.SeedConsumer(testkit.ConsumerSeed{
		ID: consumerA, ProjectAllowlist: []string{fixtureProject},
	})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerA, ProjectID: fixtureProject,
		EventTypes: []string{"review_ready"},
	})
	f.h.SeedConsumer(testkit.ConsumerSeed{
		ID: consumerB, ProjectAllowlist: []string{fixtureProject},
	})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerB, ProjectID: fixtureProject,
		EventTypes: []string{"review_ready"},
	})

	const task1 = "b1000000-0000-4000-8000-000000000001"
	const run1 = "b2000000-0000-4000-8000-000000000001"
	const task2 = "b1000000-0000-4000-8000-000000000002"
	const run2 = "b2000000-0000-4000-8000-000000000002"
	baseTime := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	seedReviewState(f, t, task1, run1, fixtureProject, fixtureHeadA, baseTime)
	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 50})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("first Poll: %v", err)
	}

	// Supersede the first review_ready event and its deliveries.
	f.h.SetTaskStatus(task1, "ready", baseTime.Add(time.Minute))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: task1, RunID: run1, Type: "task.reviewed",
		Data: map[string]any{"status": "ready"}, CreatedAt: baseTime.Add(time.Minute),
	})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("supersede Poll: %v", err)
	}

	// A second task produces an actionable review_ready delivery.
	seedReviewState(f, t, task2, run2, fixtureProject, fixtureHeadB, baseTime.Add(2*time.Minute))
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("second task Poll: %v", err)
	}

	// Consumer B reads its deliveries, so they move to delivered.
	apiStore := obspostgres.NewAPI(f.h.Pool, "public")
	if _, _, err := apiStore.ListDeliveries(ctx, consumerB, []uuid.UUID{projectID}, nil, 50); err != nil {
		t.Fatalf("ListDeliveries(consumer B): %v", err)
	}

	// Materialize a snapshot version for consumer A.
	materializer := snapshots.New(f.h.Pool, snapshots.Options{
		TTL: time.Hour, Schema: "public", Enrich: apiStore.Enrich,
	})
	version, err := materializer.Create(ctx, consumerA, snapshots.Filter{ProjectID: &projectID, Limit: 25})
	if err != nil {
		t.Fatalf("create snapshot: %v", err)
	}
	if version.SnapshotVersion == 0 {
		t.Fatal("snapshot version was not created")
	}

	before := loadBackupState(t, f.h.Pool)
	if before.events == 0 || before.snapshots == 0 || before.snapshotItems == 0 {
		t.Fatalf("backup fixture is incomplete: %+v", before)
	}
	if before.pending == 0 || before.delivered == 0 || before.superseded == 0 {
		t.Fatalf("backup fixture lacks delivery states: %+v", before)
	}
	if before.cursor == nil {
		t.Fatal("backup fixture has no durable read cursor")
	}

	tool := findDumpTool(t, f.h, f.h.Database)
	dumpPath := filepath.Join(t.TempDir(), "taskmesh-observer.dump")
	tool.dump(t, f.h.Database, f.h.DSN, dumpPath)

	restoreDatabase, restoreDSN := f.h.CreateDatabase("tm_obs_restore_")
	tool.restore(t, restoreDatabase, restoreDSN, dumpPath)

	restorePool, err := pgxpool.New(ctx, restoreDSN)
	if err != nil {
		t.Fatalf("connect the restored database: %v", err)
	}
	t.Cleanup(restorePool.Close)

	after := loadBackupState(t, restorePool)
	if after.events != before.events || after.eventKeys != before.eventKeys {
		t.Fatalf("events after restore = %d/%d keys, want %d/%d",
			after.events, after.eventKeys, before.events, before.eventKeys)
	}
	if after.cursor == nil || before.cursor == nil || *after.cursor != *before.cursor {
		t.Fatalf("read_cursor after restore = %v, want %v", after.cursor, before.cursor)
	}
	if after.pending != before.pending || after.delivered != before.delivered {
		t.Fatalf("deliveries after restore = %d pending / %d delivered, want %d/%d",
			after.pending, after.delivered, before.pending, before.delivered)
	}
	if after.superseded != before.superseded || after.superseded == 0 {
		t.Fatalf("superseded deliveries after restore = %d, want %d", after.superseded, before.superseded)
	}
	if after.snapshots != before.snapshots || after.snapshotItems != before.snapshotItems {
		t.Fatalf("snapshots after restore = %d/%d, want %d/%d",
			after.snapshots, after.snapshotItems, before.snapshots, before.snapshotItems)
	}
	if after.mutations != before.mutations {
		t.Fatalf("delivery mutations after restore = %d, want %d", after.mutations, before.mutations)
	}
	if after.pendingID != before.pendingID || after.pendingKey != before.pendingKey {
		t.Fatalf("unacked delivery after restore = %q/%q, want %q/%q",
			after.pendingID, after.pendingKey, before.pendingID, before.pendingKey)
	}

	// Runbook: roles exist and provision_roles.sql is idempotent; the schema
	// owner and grants are restored.
	var roles int
	if err := restorePool.QueryRow(ctx, `
		SELECT count(*) FROM pg_roles
		WHERE rolname IN ('taskmesh_observer', 'taskmesh_observer_migrator')`).Scan(&roles); err != nil {
		t.Fatalf("read roles: %v", err)
	}
	if roles != 2 {
		t.Fatalf("observer roles present = %d, want 2", roles)
	}
	provisionSQL, err := os.ReadFile("../../deploy/observer/provision_roles.sql")
	if err != nil {
		t.Fatalf("read provision_roles.sql: %v", err)
	}
	if _, err := restorePool.Exec(ctx, string(provisionSQL)); err != nil {
		t.Fatalf("run provision_roles.sql after restore: %v", err)
	}

	var owner string
	if err := restorePool.QueryRow(ctx, `
		SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = 'observer'`).Scan(&owner); err != nil {
		t.Fatalf("read observer schema owner: %v", err)
	}
	if owner != testkit.MigratorRole {
		t.Fatalf("observer schema owner = %q, want %q", owner, testkit.MigratorRole)
	}

	var viewsGranted bool
	if err := restorePool.QueryRow(ctx, `
		SELECT bool_and(has_table_privilege($1, view_name, 'SELECT'))
		FROM unnest(ARRAY[
			'public.observer_project_metadata',
			'public.observer_task_metadata',
			'public.observer_run_metadata',
			'public.observer_run_git_metadata',
			'public.observer_event_metadata'
		]) AS view_name`, testkit.RuntimeRole).Scan(&viewsGranted); err != nil {
		t.Fatalf("check view grants: %v", err)
	}
	if !viewsGranted {
		t.Fatal("runtime role lacks SELECT on one of the five TaskMesh views after restore")
	}

	var schemaUsage, eventsSelect, eventsInsert, auditInsert bool
	var auditUpdate bool
	if err := restorePool.QueryRow(ctx, `
		SELECT has_schema_privilege($1, 'observer', 'USAGE'),
		       has_table_privilege($1, 'observer.observer_events', 'SELECT'),
		       has_table_privilege($1, 'observer.observer_events', 'INSERT'),
		       has_table_privilege($1, 'observer.observer_audit', 'INSERT'),
		       has_table_privilege($1, 'observer.observer_audit', 'UPDATE')`,
		testkit.RuntimeRole).Scan(&schemaUsage, &eventsSelect, &eventsInsert, &auditInsert, &auditUpdate); err != nil {
		t.Fatalf("check observer table grants: %v", err)
	}
	if !schemaUsage || !eventsSelect || !eventsInsert || !auditInsert {
		t.Fatalf("runtime grants after restore = usage=%v select=%v insert=%v audit_insert=%v",
			schemaUsage, eventsSelect, eventsInsert, auditInsert)
	}
	if auditUpdate {
		t.Fatal("runtime role received UPDATE on observer_audit")
	}

	// Repeated poll on the restored database does not create duplicates.
	restoredEngine := reconcile.New(restorePool, reconcile.Options{Schema: "public", BatchSize: 50})
	result, err := restoredEngine.Poll(ctx)
	if err != nil {
		t.Fatalf("Poll after restore: %v", err)
	}
	if result.Events != 0 || result.Deliveries != 0 || result.Superseded != 0 {
		t.Fatalf("Poll after restore created work: %+v", result)
	}
	if _, err := restoredEngine.Poll(ctx); err != nil {
		t.Fatalf("second Poll after restore: %v", err)
	}
	again := loadBackupState(t, restorePool)
	if again.events != before.events || again.eventKeys != before.eventKeys || again.events != again.eventKeys {
		t.Fatalf("events after repeated poll = %d/%d keys, want %d unique", again.events, again.eventKeys, before.events)
	}
	if again.pending != before.pending || again.delivered != before.delivered || again.mutations != before.mutations {
		t.Fatalf("delivery state changed after repeated poll: %+v", again)
	}
	if again.pendingID != before.pendingID || again.pendingKey != before.pendingKey {
		t.Fatal("unacked delivery was lost after repeated poll")
	}
	if again.snapshots != before.snapshots || again.snapshotItems != before.snapshotItems {
		t.Fatal("snapshot was changed after repeated poll")
	}
}
