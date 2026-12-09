//go:build integration

package observer_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3"

	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
	observermigrations "github.com/taskmesh/taskmesh/observer/migrations"
)

// TestObserverSchemaMigratesAndReruns verifies a clean migration and an
// upgrade run: the second Apply is a no-op and keeps the schema intact.
func TestObserverSchemaMigratesAndReruns(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	required := []string{
		"observer_consumers",
		"observer_subscriptions",
		"observer_events",
		"observer_deliveries",
		"observer_dispatch_claims",
		"observer_audit",
		"observer_idempotency",
		"observer_claim_tokens",
		"observer_state",
		"observer_snapshots",
		"observer_snapshot_items",
		"observer_delivery_mutations",
		"goose_observer_version",
	}
	for _, table := range required {
		var exists bool
		if err := h.Pool.QueryRow(context.Background(), `SELECT EXISTS (
			SELECT 1 FROM information_schema.tables
			WHERE table_schema = $1 AND table_name = $2
		)`, testkit.ObserverSchema, table).Scan(&exists); err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if !exists {
			t.Errorf("table %s.%s is missing", testkit.ObserverSchema, table)
		}
	}

	expected, err := observerMigrate.ExpectedVersion()
	if err != nil {
		t.Fatalf("expected version: %v", err)
	}
	before, err := observerMigrate.CurrentVersion(context.Background(), h.Pool)
	if err != nil {
		t.Fatalf("current version: %v", err)
	}
	if before != expected {
		t.Fatalf("applied version = %d, want %d", before, expected)
	}

	if err := observerMigrate.Apply(context.Background(), h.MigrateDSN); err != nil {
		t.Fatalf("re-apply migrations: %v", err)
	}

	after, err := observerMigrate.CurrentVersion(context.Background(), h.Pool)
	if err != nil {
		t.Fatalf("current version after re-apply: %v", err)
	}
	if after != before {
		t.Fatalf("version changed on re-apply: %d -> %d", before, after)
	}
}

// TestObserverMigrationDownAndUp verifies that Down removes only the objects
// created by the migration. The observer schema and the goose version table
// must survive: goose deletes its version row after Down returns, and a later
// Up must find the schema and the table in place.
func TestObserverMigrationDownAndUp(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	ctx := context.Background()

	observerTables := []string{
		"observer_consumers",
		"observer_subscriptions",
		"observer_events",
		"observer_deliveries",
		"observer_dispatch_claims",
		"observer_audit",
		"observer_idempotency",
		"observer_claim_tokens",
		"observer_state",
		"observer_snapshots",
		"observer_snapshot_items",
		"observer_delivery_mutations",
	}

	db, err := sql.Open("pgx", h.MigrateDSN)
	if err != nil {
		t.Fatalf("open the migrator database: %v", err)
	}
	defer func() { _ = db.Close() }()

	provider, err := goose.NewProvider(goose.DialectPostgres, db, observermigrations.FS,
		goose.WithTableName(observerMigrate.VersionTable))
	if err != nil {
		t.Fatalf("create the migration provider: %v", err)
	}
	defer func() { _ = provider.Close() }()

	// Roll the whole migration set back: Down alone reverts only the latest
	// migration, and the observer schema now has more than one.
	if _, err := provider.DownTo(ctx, 0); err != nil {
		t.Fatalf("down migration: %v", err)
	}

	for _, table := range observerTables {
		if observerTableExists(t, h, table) {
			t.Errorf("table %s.%s still exists after Down", testkit.ObserverSchema, table)
		}
	}
	if !observerTableExists(t, h, "goose_observer_version") {
		t.Fatal("Down removed observer.goose_observer_version")
	}

	if err := observerMigrate.Apply(ctx, h.MigrateDSN); err != nil {
		t.Fatalf("apply after Down: %v", err)
	}

	for _, table := range observerTables {
		if !observerTableExists(t, h, table) {
			t.Errorf("table %s.%s is missing after Down -> Up", testkit.ObserverSchema, table)
		}
	}
	if err := observerMigrate.CheckVersion(ctx, h.Pool); err != nil {
		t.Fatalf("CheckVersion after Down -> Up: %v", err)
	}
}

// TestObserverEventUniqueness verifies the event uniqueness contract: only
// event_key is unique and no unique index involves updated_at.
func TestObserverEventUniqueness(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	indexes := tableIndexes(t, h, "observer_events")

	eventKeyUnique := false
	for name, definition := range indexes {
		if strings.Contains(definition, "UNIQUE") && strings.Contains(definition, "(event_key)") {
			eventKeyUnique = true
		}
		if strings.Contains(definition, "UNIQUE") && strings.Contains(definition, "updated_at") {
			t.Errorf("index %s makes updated_at unique: %s", name, definition)
		}
	}
	if !eventKeyUnique {
		t.Errorf("UNIQUE(event_key) is missing, indexes: %v", indexes)
	}

	// The same event_key must be rejected by the database.
	insertEvent(t, h, "11111111-1111-4111-8111-111111111111",
		"11111111-1111-4111-8111-111111111111||cancelled||")
	requireSQLState(t, insertEventErr(h, "22222222-2222-4222-8222-222222222222",
		"11111111-1111-4111-8111-111111111111||cancelled||"), "23505")
}

// TestObserverDispatchClaimActiveUniqueness verifies the partial unique index:
// two active claims for one result_key are rejected, two closed claims are
// allowed.
func TestObserverDispatchClaimActiveUniqueness(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	consumer := "cns_claims"
	insertConsumer(t, h, consumer)
	eventID := "33333333-3333-4333-8333-333333333333"
	insertEvent(t, h, eventID, "33333333-3333-4333-8333-333333333333||failed||")

	const resultKey = "33333333-3333-4333-8333-333333333333|44444444-4444-4444-8444-444444444444|7|abcdef0123456789abcdef0123456789abcdef01"

	insertClaim(t, h, "clm_active", eventID, consumer, resultKey, "active")
	requireSQLState(t, insertClaimErr(h, "clm_second", eventID, consumer, resultKey, "active"), "23505")

	// Closing the first claim frees the partial index for the next active one.
	h.Exec(`UPDATE observer.observer_dispatch_claims SET status = 'released' WHERE claim_id = 'clm_active'`)
	insertClaim(t, h, "clm_completed", eventID, consumer, resultKey, "completed")
	insertClaim(t, h, "clm_next", eventID, consumer, resultKey, "active")

	var active int
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM observer.observer_dispatch_claims WHERE result_key = $1 AND status = 'active'`,
		resultKey).Scan(&active); err != nil {
		t.Fatalf("count active claims: %v", err)
	}
	if active != 1 {
		t.Fatalf("active claims = %d, want 1", active)
	}
}

// TestObserverIndexes verifies the indexes required by the API queries.
func TestObserverIndexes(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	requireIndex(t, tableIndexes(t, h, "observer_deliveries"), "(consumer_id, delivery_cursor)")
	requireIndex(t, tableIndexes(t, h, "observer_deliveries"), "(consumer_id, status, delivery_cursor)")
	requireIndex(t, tableIndexes(t, h, "observer_snapshot_items"), "(snapshot_version, updated_at, task_id)")
	requireIndex(t, tableIndexes(t, h, "observer_delivery_mutations"), "(delivery_id, mutation_seq DESC)")
	requireIndex(t, tableIndexes(t, h, "observer_dispatch_claims"), "WHERE (status = 'active'")
}

// TestObserverRuntimeRolePrivileges verifies the runtime grant matrix on a
// real database: the runtime writes observer state, cannot rewrite the
// append-only journal, cannot run DDL and cannot read TaskMesh tables.
func TestObserverRuntimeRolePrivileges(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	ctx := context.Background()
	insertAsRuntime := func(statement string, args ...any) error {
		return h.ExecAsRole(testkit.RuntimeRole, statement, args...)
	}

	if err := insertAsRuntime(`INSERT INTO observer.observer_consumers (consumer_id, display_name, token_hash)
		VALUES ('cns_runtime', 'runtime', 'hash')`); err != nil {
		t.Fatalf("runtime INSERT into observer_consumers failed: %v", err)
	}
	if err := insertAsRuntime(`INSERT INTO observer.observer_events
		(event_id, event_key, event_type, project_id, project_name, task_id, task_title, status, source_cursor)
		VALUES ('55555555-5555-4555-8555-555555555555', 'runtime|event', 'review_ready',
		        '66666666-6666-4666-8666-666666666666', 'alpha',
		        '77777777-7777-4777-8777-777777777777', 'Task', 'review', 'src1_runtime')`); err != nil {
		t.Fatalf("runtime INSERT into observer_events failed: %v", err)
	}
	if err := insertAsRuntime(`INSERT INTO observer.observer_state (id) VALUES (1)`); err != nil {
		t.Fatalf("runtime INSERT into observer_state failed: %v", err)
	}

	// One delivery and its journal row, written by the administrative user.
	h.Exec(`INSERT INTO observer.observer_deliveries
		(delivery_id, delivery_cursor, event_id, consumer_id)
		VALUES ('dlv_runtime', 1, '55555555-5555-4555-8555-555555555555', 'cns_runtime')`)
	h.Exec(`INSERT INTO observer.observer_delivery_mutations (mutation_seq, delivery_id, mutation)
		VALUES (1, 'dlv_runtime', 'create')`)

	requireSQLState(t, insertAsRuntime(
		`UPDATE observer.observer_delivery_mutations SET mutation = 'ack' WHERE mutation_seq = 1`), "42501")
	requireSQLState(t, insertAsRuntime(
		`DELETE FROM observer.observer_delivery_mutations WHERE mutation_seq = 1`), "42501")
	requireSQLState(t, insertAsRuntime(`CREATE TABLE observer.runtime_forbidden (id integer)`), "42501")
	requireSQLState(t, insertAsRuntime(`SELECT count(*) FROM public.tasks`), "42501")
	requireSQLState(t, insertAsRuntime(
		`INSERT INTO public.tasks (project_id, title, status)
		 VALUES ('88888888-8888-4888-8888-888888888888', 'x', 'pending')`), "42501")

	// The view contract stays readable.
	if err := insertAsRuntime(`SELECT count(*) FROM public.observer_task_metadata`); err != nil {
		t.Fatalf("runtime SELECT on the observer view failed: %v", err)
	}

	var usage, create bool
	if err := h.Pool.QueryRow(ctx, `SELECT has_schema_privilege($1, $2, 'USAGE')`,
		testkit.RuntimeRole, testkit.ObserverSchema).Scan(&usage); err != nil {
		t.Fatalf("has_schema_privilege(USAGE): %v", err)
	}
	if !usage {
		t.Error("runtime role must have USAGE on the observer schema")
	}
	if err := h.Pool.QueryRow(ctx, `SELECT has_schema_privilege($1, $2, 'CREATE')`,
		testkit.RuntimeRole, testkit.ObserverSchema).Scan(&create); err != nil {
		t.Fatalf("has_schema_privilege(CREATE): %v", err)
	}
	if create {
		t.Error("runtime role must not have CREATE on the observer schema")
	}
}

// TestObserverRuntimeRoleRestrictions verifies the narrowed grant matrix
// (OBS-012b/OBS-013): audit and idempotency are append-only, events and
// deliveries are never deleted by the runtime, and observer_state stays a
// singleton (STORE-006, STORE-015, STORE-019).
func TestObserverRuntimeRoleRestrictions(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	asRuntime := func(statement string) error {
		return h.ExecAsRole(testkit.RuntimeRole, statement)
	}

	requireSQLState(t, asRuntime(`UPDATE observer.observer_audit SET operation = operation`), "42501")
	requireSQLState(t, asRuntime(`UPDATE observer.observer_idempotency SET response = response`), "42501")
	requireSQLState(t, asRuntime(`DELETE FROM observer.observer_events`), "42501")
	requireSQLState(t, asRuntime(`DELETE FROM observer.observer_deliveries`), "42501")
	requireSQLState(t, asRuntime(`INSERT INTO observer.observer_state (id) VALUES (2)`), "23514")

	// CheckVersion runs as the runtime role, so it must keep reading the goose
	// version table after the SELECT grant was narrowed to an explicit list.
	if err := asRuntime(`SELECT max(version_id) FROM observer.goose_observer_version WHERE is_applied`); err != nil {
		t.Fatalf("runtime SELECT on observer.goose_observer_version failed: %v", err)
	}
}

// TestObserverSchemaOwnership verifies that the migrator, not the runtime,
// owns the observer schema.
func TestObserverSchemaOwnership(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	var owner string
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = $1`,
		testkit.ObserverSchema).Scan(&owner); err != nil {
		t.Fatalf("read the schema owner: %v", err)
	}
	if owner != testkit.MigratorRole {
		t.Fatalf("observer schema owner = %s, want %s", owner, testkit.MigratorRole)
	}

	var runtimeOwns bool
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT EXISTS (SELECT 1 FROM pg_namespace
		 WHERE nspname = $1 AND nspowner = (SELECT oid FROM pg_roles WHERE rolname = $2))`,
		testkit.ObserverSchema, testkit.RuntimeRole).Scan(&runtimeOwns); err != nil {
		t.Fatalf("check runtime ownership: %v", err)
	}
	if runtimeOwns {
		t.Error("runtime role must not own the observer schema")
	}
}

// TestCheckVersion verifies the startup guard: a missing schema, a matching
// schema and a mismatched version.
func TestCheckVersion(t *testing.T) {
	h := testkit.New(t, testkit.Options{WithoutObserverMigrations: true})
	ctx := context.Background()

	err := observerMigrate.CheckVersion(ctx, h.Pool)
	if !errors.Is(err, observerMigrate.ErrSchemaNotMigrated) {
		t.Fatalf("CheckVersion on an unmigrated database = %v, want ErrSchemaNotMigrated", err)
	}

	if err := observerMigrate.Apply(ctx, h.MigrateDSN); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	if err := observerMigrate.CheckVersion(ctx, h.Pool); err != nil {
		t.Fatalf("CheckVersion after migrate: %v", err)
	}

	h.Exec(`UPDATE observer.goose_observer_version SET version_id = version_id + 100 WHERE is_applied`)
	err = observerMigrate.CheckVersion(ctx, h.Pool)
	if !errors.Is(err, observerMigrate.ErrSchemaVersionMismatch) {
		t.Fatalf("CheckVersion on a mismatched database = %v, want ErrSchemaVersionMismatch", err)
	}
}

func observerTableExists(t *testing.T, h *testkit.Harness, table string) bool {
	t.Helper()

	var exists bool
	if err := h.Pool.QueryRow(context.Background(), `SELECT EXISTS (
		SELECT 1 FROM information_schema.tables
		WHERE table_schema = $1 AND table_name = $2
	)`, testkit.ObserverSchema, table).Scan(&exists); err != nil {
		t.Fatalf("check table %s: %v", table, err)
	}
	return exists
}

func tableIndexes(t *testing.T, h *testkit.Harness, table string) map[string]string {
	t.Helper()

	rows, err := h.Pool.Query(context.Background(),
		`SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = $1 AND tablename = $2`,
		testkit.ObserverSchema, table)
	if err != nil {
		t.Fatalf("read indexes of %s: %v", table, err)
	}
	defer rows.Close()

	out := map[string]string{}
	for rows.Next() {
		var name, definition string
		if err := rows.Scan(&name, &definition); err != nil {
			t.Fatalf("scan index of %s: %v", table, err)
		}
		out[name] = definition
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read indexes of %s: %v", table, err)
	}
	return out
}

func requireIndex(t *testing.T, indexes map[string]string, fragment string) {
	t.Helper()
	for _, definition := range indexes {
		if strings.Contains(definition, fragment) {
			return
		}
	}
	t.Errorf("index containing %q is missing, indexes: %v", fragment, indexes)
}

func insertConsumer(t *testing.T, h *testkit.Harness, consumerID string) {
	t.Helper()
	h.Exec(`INSERT INTO observer.observer_consumers (consumer_id, display_name, token_hash)
		VALUES ($1, $2, $3)`, consumerID, consumerID, "hash-"+consumerID)
}

func insertEvent(t *testing.T, h *testkit.Harness, eventID, eventKey string) {
	t.Helper()
	if err := insertEventErr(h, eventID, eventKey); err != nil {
		t.Fatalf("insert event %s: %v", eventID, err)
	}
}

func insertEventErr(h *testkit.Harness, eventID, eventKey string) error {
	_, err := h.Pool.Exec(context.Background(), `INSERT INTO observer.observer_events
		(event_id, event_key, event_type, project_id, project_name, task_id, task_title, status, source_cursor)
		VALUES ($1, $2, 'review_ready', '99999999-9999-4999-8999-999999999999', 'alpha',
		        'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 'Task', 'review', 'src1_event')`,
		eventID, eventKey)
	return err
}

func insertClaim(t *testing.T, h *testkit.Harness, claimID, eventID, consumer, resultKey, status string) {
	t.Helper()
	if err := insertClaimErr(h, claimID, eventID, consumer, resultKey, status); err != nil {
		t.Fatalf("insert claim %s: %v", claimID, err)
	}
}

func insertClaimErr(h *testkit.Harness, claimID, eventID, consumer, resultKey, status string) error {
	_, err := h.Pool.Exec(context.Background(), `INSERT INTO observer.observer_dispatch_claims
		(claim_id, event_id, consumer_id, result_key, task_id, run_id, run_task_revision,
		 head_commit, status, lease_expires_at, claim_token)
		VALUES ($1, $2, $3, $4,
		        'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
		        'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', 7,
		        'abcdef0123456789abcdef0123456789abcdef01', $5, now() + interval '30 minutes', 1)`,
		claimID, eventID, consumer, resultKey, status)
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
