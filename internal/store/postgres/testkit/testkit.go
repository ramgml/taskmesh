// Package testkit provides the PostgreSQL integration test harness.
//
// The harness gives every test its own PostgreSQL schema, applies a
// caller-supplied migration set, and can freeze database time. Tests running
// in parallel never share a schema.
//
// The harness MUST NOT be silently skipped in a release gate: integration
// tests fail loudly when the database is unavailable unless the caller
// explicitly requests a unit-only run.
package testkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvTestDatabaseURL is the environment variable holding the connection
// string of the PostgreSQL instance used by integration tests.
const EnvTestDatabaseURL = "TEST_DATABASE_URL"

// EnvUnitOnly explicitly requests that integration tests are skipped.
const EnvUnitOnly = "TASKMESH_INTEGRATION"

// UnitOnlyValue is the value of EnvUnitOnly that requests skipping.
const UnitOnlyValue = "unit-only"

// DSN returns the connection string for integration tests.
//
// It returns an error when the database is not configured and the caller has
// not explicitly requested a unit-only run.
func DSN() (string, error) {
	dsn := strings.TrimSpace(os.Getenv(EnvTestDatabaseURL))
	if dsn != "" {
		return dsn, nil
	}
	if strings.TrimSpace(os.Getenv(EnvUnitOnly)) == UnitOnlyValue {
		return "", nil
	}
	return "", fmt.Errorf(
		"testkit: %s is not set; integration tests require a PostgreSQL instance "+
			"(set %s=%s to run unit tests only)", EnvTestDatabaseURL, EnvUnitOnly, UnitOnlyValue)
}

// UnitOnly reports whether the caller explicitly requested a unit-only run.
func UnitOnly() bool {
	return strings.TrimSpace(os.Getenv(EnvUnitOnly)) == UnitOnlyValue
}

// Options configure a test database.
type Options struct {
	// Migrations is the migration filesystem applied after the schema is
	// created. When nil the schema stays empty.
	Migrations MigrationSource
	// FrozenTime pins database time to the given instant. When nil the
	// database clock is used.
	FrozenTime *time.Time
	// MaxConns bounds the pool size of the test database.
	MaxConns int32
}

// MigrationSource points to a set of goose migrations.
type MigrationSource struct {
	// FS is the filesystem holding the migration files.
	FS fs.FS
	// Dir is the directory inside FS holding the migrations. When empty
	// the root of FS is used.
	Dir string
}

// Harness is an isolated test database.
type Harness struct {
	// Pool is the connection pool bound to the test schema.
	Pool *pgxpool.Pool
	// Schema is the name of the isolated schema.
	Schema string

	t        *testing.T
	baseDSN  string
	adminDSN string
	clock    *clockControl
	once     sync.Once
}

// New creates an isolated test database for the given test.
//
// The schema is dropped and the pool is closed when the test finishes.
func New(t *testing.T, opts Options) *Harness {
	t.Helper()

	dsn, err := DSN()
	if err != nil {
		t.Fatalf("testkit: %v", err)
	}
	if dsn == "" {
		t.Skipf("testkit: %s=%s requested, skipping integration test", EnvUnitOnly, UnitOnlyValue)
	}

	h := &Harness{
		t:        t,
		baseDSN:  dsn,
		adminDSN: adminDSN(dsn),
	}

	schema := "tm_test_" + randomToken()
	h.Schema = schema
	// Every session of this harness reports a unique application name, so
	// that the cleanup can terminate the sessions that still hold locks on
	// the test schema.
	appName := "taskmesh-test-" + randomToken()

	adminPool, err := pgxpool.New(ctxBackground(), h.adminDSN)
	if err != nil {
		t.Fatalf("testkit: connect admin database: %v", err)
	}
	defer adminPool.Close()

	if _, err := adminPool.Exec(ctxBackground(),
		"CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatalf("testkit: create schema %s: %v", schema, err)
	}

	t.Cleanup(func() {
		cleanupPool, err := pgxpool.New(ctxBackground(), h.adminDSN)
		if err != nil {
			t.Logf("testkit: cleanup connect failed: %v", err)
			h.Close()
			return
		}
		defer cleanupPool.Close()

		// A failed test may leave a transaction open on the test schema.
		// Terminating those sessions releases the locks; otherwise the
		// pool close and the DROP SCHEMA below would block forever.
		if _, err := cleanupPool.Exec(ctxBackground(),
			`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			 WHERE datname = current_database() AND application_name = $1 AND pid <> pg_backend_pid()`,
			appName); err != nil {
			t.Logf("testkit: terminate test sessions failed: %v", err)
		}

		h.Close()

		if _, err := cleanupPool.Exec(ctxBackground(),
			"DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
			t.Logf("testkit: drop schema %s failed: %v", schema, err)
		}
	})

	poolCfg, err := pgxpool.ParseConfig(h.baseDSN)
	if err != nil {
		t.Fatalf("testkit: parse DSN: %v", err)
	}
	poolCfg.ConnConfig.RuntimeParams["search_path"] = schema + ",pg_catalog,public"
	poolCfg.ConnConfig.RuntimeParams["application_name"] = appName
	poolCfg.MaxConns = opts.MaxConns
	if poolCfg.MaxConns == 0 {
		// The concurrency tests open many transactions at once, so the
		// pool must be larger than the default of a single CPU core. The
		// value stays moderate: the packages of a test run share the
		// connection limit of the server.
		poolCfg.MaxConns = 24
	}
	poolCfg.MinConns = 1

	pool, err := pgxpool.NewWithConfig(ctxBackground(), poolCfg)
	if err != nil {
		t.Fatalf("testkit: create pool: %v", err)
	}
	h.Pool = pool

	if err := pool.Ping(ctxBackground()); err != nil {
		t.Fatalf("testkit: ping test database: %v", err)
	}

	h.clock = newClockControl(pool)
	if err := h.clock.install(); err != nil {
		t.Fatalf("testkit: %v", err)
	}

	if opts.Migrations.FS != nil {
		if err := h.Migrate(opts.Migrations); err != nil {
			t.Fatalf("testkit: apply migrations: %v", err)
		}
	}

	if opts.FrozenTime != nil {
		h.FreezeTime(*opts.FrozenTime)
	}

	return h
}

// Migrate applies the given migrations to the test schema.
func (h *Harness) Migrate(src MigrationSource) error {
	h.t.Helper()
	if src.FS == nil {
		return nil
	}
	dir := src.Dir
	if dir == "" {
		dir = "."
	}
	return applyMigrations(h.Pool, src.FS, dir)
}

// Close closes the pool of the harness.
//
// The pool close is bounded: a test that left a transaction open must not
// block the whole test binary.
func (h *Harness) Close() {
	h.once.Do(func() {
		if h.Pool == nil {
			return
		}
		done := make(chan struct{})
		go func() {
			h.Pool.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	})
}

// DBTime returns the current database time of the harness.
func (h *Harness) DBTime() time.Time {
	h.t.Helper()
	var now time.Time
	if err := h.Pool.QueryRow(ctxBackground(), "SELECT now()").Scan(&now); err != nil {
		h.t.Fatalf("testkit: read db time: %v", err)
	}
	return now
}

// FreezeTime pins the database clock to the given instant.
func (h *Harness) FreezeTime(at time.Time) {
	h.t.Helper()
	h.clock.freeze(at)
}

// AdvanceTime moves the frozen database clock forward.
func (h *Harness) AdvanceTime(delta time.Duration) {
	h.t.Helper()
	h.clock.advance(delta)
}

// Exec runs a statement against the test database.
func (h *Harness) Exec(query string, args ...any) {
	h.t.Helper()
	if _, err := h.Pool.Exec(ctxBackground(), query, args...); err != nil {
		h.t.Fatalf("testkit: exec %q: %v", query, err)
	}
}

// QueryRow runs a query returning a single row.
func (h *Harness) QueryRow(query string, args ...any) pgx.Row {
	h.t.Helper()
	return h.Pool.QueryRow(ctxBackground(), query, args...)
}

// Query runs a query returning multiple rows.
func (h *Harness) Query(query string, args ...any) (pgx.Rows, error) {
	return h.Pool.Query(ctxBackground(), query, args...)
}

// Truncate empties the given tables. It is a generic helper: domain specific
// fixtures belong to the tasks that own the corresponding tables.
func (h *Harness) Truncate(tables ...string) {
	h.t.Helper()
	if len(tables) == 0 {
		return
	}
	quoted := make([]string, 0, len(tables))
	for _, table := range tables {
		quoted = append(quoted, pgx.Identifier{table}.Sanitize())
	}
	h.Exec("TRUNCATE " + strings.Join(quoted, ", ") + " CASCADE")
}

// InsertRow inserts one row into the given table using the supplied column
// values and returns the value of the "id" column.
//
// The helper is intentionally generic: it lets a task own its own fixtures
// without the harness knowing the production schema. Identifiers are
// returned as strings because TaskMesh uses UUID primary keys.
func (h *Harness) InsertRow(table string, columns []string, values []any) string {
	h.t.Helper()
	if len(columns) != len(values) {
		h.t.Fatalf("testkit: column/value count mismatch for %s", table)
	}
	placeholders := make([]string, 0, len(columns))
	for range columns {
		placeholders = append(placeholders, "$PLACEHOLDER")
	}
	args := make([]any, 0, len(values))
	for i, value := range values {
		args = append(args, value)
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}

	quotedCols := make([]string, 0, len(columns))
	for _, column := range columns {
		quotedCols = append(quotedCols, pgx.Identifier{column}.Sanitize())
	}

	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) RETURNING id",
		pgx.Identifier{table}.Sanitize(),
		strings.Join(quotedCols, ", "),
		strings.Join(placeholders, ", "))

	var id string
	if err := h.Pool.QueryRow(ctxBackground(), query, args...).Scan(&id); err != nil {
		h.t.Fatalf("testkit: insert into %s: %v", table, err)
	}
	return id
}

func randomToken() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		panic(fmt.Sprintf("testkit: read random bytes: %v", err))
	}
	return hex.EncodeToString(buf)
}

func ctxBackground() context.Context {
	return context.Background()
}

// adminDSN rewrites the database name of a DSN so that administrative
// statements (CREATE SCHEMA, DROP SCHEMA) run outside of the test schema.
func adminDSN(dsn string) string {
	parsed, err := pgx.ParseConfig(dsn)
	if err != nil {
		return dsn
	}
	parsed.Database = "postgres"
	return parsed.ConnString()
}
