// Package testkit provides an isolated PostgreSQL database for observer
// integration tests.
//
// Unlike the TaskMesh testkit, the observer needs a real schema and real
// cluster roles: the observer migration creates the observer schema as
// taskmesh_observer_migrator and grants explicit privileges to
// taskmesh_observer. The harness therefore creates a temporary database
// (tm_obs_test_<random>) on the TEST_DATABASE_URL instance, provisions both
// roles when they are absent, applies the TaskMesh migrations as the
// administrative user and the observer migrations as the migrator role.
//
// Every test gets a clean database; there is no truncation between tests.
// The database and the roles created by the harness are removed in cleanup;
// roles that existed before the test are left alone.
package testkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
	taskmeshmigrations "github.com/taskmesh/taskmesh/migrations"
)

// EnvTestDatabaseURL is the environment variable holding the connection
// string of the PostgreSQL instance used by integration tests.
const EnvTestDatabaseURL = "TEST_DATABASE_URL"

// EnvUnitOnly explicitly requests that integration tests are skipped.
const EnvUnitOnly = "TASKMESH_INTEGRATION"

// UnitOnlyValue is the value of EnvUnitOnly that requests skipping.
const UnitOnlyValue = "unit-only"

// ObserverSchema is the schema created by the observer migrations.
const ObserverSchema = observerMigrate.Schema

// RuntimeRole is the observer runtime role.
const RuntimeRole = "taskmesh_observer"

// MigratorRole owns the observer schema and applies its migrations.
const MigratorRole = "taskmesh_observer_migrator"

// Options configure the test harness.
type Options struct {
	// WithoutObserverMigrations leaves the observer schema empty. The
	// TaskMesh migrations and both roles are still provisioned, so a test
	// can check the startup failure of an unmigrated database.
	WithoutObserverMigrations bool
}

// Harness is an isolated observer test database.
type Harness struct {
	// Pool is a superuser pool bound to the temporary database.
	Pool *pgxpool.Pool
	// DSN is the superuser connection string of the temporary database.
	DSN string
	// MigrateDSN is the taskmesh_observer_migrator connection string of the
	// temporary database.
	MigrateDSN string
	// Database is the name of the temporary database.
	Database string

	t            *testing.T
	baseDSN      string
	adminPool    *pgxpool.Pool
	createdRoles []string
}

// DSN returns the connection string for integration tests.
//
// It reports an error when the database is not configured and the caller has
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
		"observer testkit: %s is not set; integration tests require a PostgreSQL instance "+
			"(set %s=%s to run unit tests only)", EnvTestDatabaseURL, EnvUnitOnly, UnitOnlyValue)
}

// New creates an isolated observer test database for the given test.
func New(t *testing.T, opts Options) *Harness {
	t.Helper()

	baseDSN, err := DSN()
	if err != nil {
		t.Fatalf("observer testkit: %v", err)
	}
	if baseDSN == "" {
		t.Skipf("observer testkit: %s=%s requested, skipping integration test",
			EnvUnitOnly, UnitOnlyValue)
	}

	ctx := context.Background()

	adminPool, err := newPool(baseDSN, "postgres")
	if err != nil {
		t.Fatalf("observer testkit: connect the administrative database: %v", err)
	}
	// Registered first, so it runs last: the harness cleanup needs it.
	t.Cleanup(adminPool.Close)

	h := &Harness{t: t, baseDSN: baseDSN, adminPool: adminPool}
	h.createRoles()

	database := "tm_obs_test_" + randomToken()
	h.Database = database
	if _, err := adminPool.Exec(ctx, "CREATE DATABASE "+quote(database)); err != nil {
		t.Fatalf("observer testkit: create the temporary database: %v", err)
	}
	t.Cleanup(h.cleanup)

	h.MigrateDSN, err = migratorDSN(baseDSN, database)
	if err != nil {
		t.Fatalf("observer testkit: build the migrator DSN: %v", err)
	}
	h.DSN, err = databaseDSN(baseDSN, database)
	if err != nil {
		t.Fatalf("observer testkit: build the database DSN: %v", err)
	}

	pool, err := newPool(baseDSN, database)
	if err != nil {
		t.Fatalf("observer testkit: connect the temporary database: %v", err)
	}
	h.Pool = pool

	if _, err := adminPool.Exec(ctx, "GRANT CREATE ON DATABASE "+quote(database)+
		" TO "+quote(MigratorRole)); err != nil {
		t.Fatalf("observer testkit: grant CREATE to the migrator role: %v", err)
	}

	if err := applyTaskMeshMigrations(pool); err != nil {
		t.Fatalf("observer testkit: apply the TaskMesh migrations: %v", err)
	}

	if !opts.WithoutObserverMigrations {
		if err := observerMigrate.Apply(ctx, h.MigrateDSN); err != nil {
			t.Fatalf("observer testkit: apply the observer migrations: %v", err)
		}
	}

	return h
}

// CreateDatabase creates an additional empty temporary database on the same
// instance as the harness database and removes it in cleanup. It is used by
// the backup/restore test to restore a dump without touching the source.
func (h *Harness) CreateDatabase(prefix string) (string, string) {
	h.t.Helper()

	database := prefix + randomToken()
	ctx := context.Background()
	if _, err := h.adminPool.Exec(ctx, "CREATE DATABASE "+quote(database)); err != nil {
		h.t.Fatalf("observer testkit: create database %s: %v", database, err)
	}
	h.t.Cleanup(func() {
		if _, err := h.adminPool.Exec(context.Background(),
			"DROP DATABASE IF EXISTS "+quote(database)+" WITH (FORCE)"); err != nil {
			h.t.Logf("observer testkit: drop database %s: %v", database, err)
		}
	})

	dsn, err := databaseDSN(h.baseDSN, database)
	if err != nil {
		h.t.Fatalf("observer testkit: build the DSN of %s: %v", database, err)
	}
	return database, dsn
}

// Exec runs a statement as the administrative user.
func (h *Harness) Exec(query string, args ...any) {
	h.t.Helper()
	if _, err := h.Pool.Exec(context.Background(), query, args...); err != nil {
		h.t.Fatalf("observer testkit: exec %q: %v", query, err)
	}
}

// ExecAsRole runs one statement inside a transaction under the given role.
//
// A failing statement aborts its own transaction, so callers can assert the
// SQLSTATE of an expected denial without breaking the pool.
func (h *Harness) ExecAsRole(role, statement string, args ...any) error {
	h.t.Helper()

	ctx := context.Background()
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+quote(role)); err != nil {
		return fmt.Errorf("set role %s: %w", role, err)
	}
	if _, err := tx.Exec(ctx, statement, args...); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Close closes the pool of the harness.
func (h *Harness) Close() {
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
}

func (h *Harness) createRoles() {
	h.t.Helper()

	for _, role := range []string{RuntimeRole, MigratorRole} {
		if roleExists(h.adminPool, role) {
			continue
		}
		_, err := h.adminPool.Exec(context.Background(),
			"CREATE ROLE "+quote(role)+" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE")
		if err != nil {
			var pgErr *pgconn.PgError
			// A concurrent test binary may create the same cluster role between
			// roleExists and CREATE ROLE. PostgreSQL then reports either
			// duplicate_object (42710) or, through the pg_authid_rolname_index
			// unique index, unique_violation (23505). Both mean "the role is
			// already there", so both are accepted.
			if errors.As(err, &pgErr) && (pgErr.Code == "42710" || pgErr.Code == "23505") {
				continue
			}
			h.t.Fatalf("observer testkit: create role %s: %v", role, err)
		}
		h.createdRoles = append(h.createdRoles, role)
	}
}

func (h *Harness) cleanup() {
	h.t.Helper()

	h.Close()
	ctx := context.Background()

	if _, err := h.adminPool.Exec(ctx,
		"DROP DATABASE IF EXISTS "+quote(h.Database)+" WITH (FORCE)"); err != nil {
		h.t.Logf("observer testkit: drop database %s: %v", h.Database, err)
	}

	for _, role := range h.createdRoles {
		if err := dropRole(ctx, h.adminPool, role); err != nil {
			h.t.Logf("observer testkit: drop role %s: %v", role, err)
		}
	}
}

// newPool opens a pool against the given database of the DSN instance.
//
// The database name is set on the parsed config: pgxpool.NewWithConfig
// honours the field, while ConnString keeps the original value.
func newPool(dsn, database string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse the DSN: %w", err)
	}
	cfg.ConnConfig.Database = database
	cfg.MaxConns = 4
	cfg.MinConns = 1
	return pgxpool.NewWithConfig(context.Background(), cfg)
}

// applyTaskMeshMigrations applies the TaskMesh migrations as the
// administrative user.
func applyTaskMeshMigrations(pool *pgxpool.Pool) error {
	connConfig := pool.Config().ConnConfig.Copy()
	sqlDB := stdlib.OpenDB(*connConfig)
	defer sqlDB.Close()

	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, taskmeshmigrations.FS,
		goose.WithDisableGlobalRegistry(true),
		goose.WithLogger(goose.NopLogger()))
	if err != nil {
		return fmt.Errorf("create the migration provider: %w", err)
	}
	defer provider.Close()

	if _, err := provider.Up(context.Background()); err != nil {
		return fmt.Errorf("apply the migrations: %w", err)
	}
	return nil
}

// dropRole removes a role created by the harness.
//
// Grants are dependent privileges of a cluster role, so the role cannot be
// dropped until they are revoked. The helper retries because a concurrent
// test package may hold a catalog lock.
func dropRole(ctx context.Context, pool *pgxpool.Pool, role string) error {
	quoted := quote(role)

	var lastErr error
	for attempt := 0; attempt < 40; attempt++ {
		if !roleExists(pool, role) {
			return nil
		}
		_, _ = pool.Exec(ctx, "DROP OWNED BY "+quoted)
		database := quote(pool.Config().ConnConfig.Database)
		_, _ = pool.Exec(ctx, "REVOKE ALL ON DATABASE "+database+" FROM "+quoted)
		if _, err := pool.Exec(ctx, "DROP ROLE IF EXISTS "+quoted); err == nil {
			return nil
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	return lastErr
}

func roleExists(pool *pgxpool.Pool, role string) bool {
	var exists bool
	if err := pool.QueryRow(context.Background(),
		"SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)", role).Scan(&exists); err != nil {
		return false
	}
	return exists
}

// databaseDSN builds the connection string of the temporary database.
func databaseDSN(baseDSN, database string) (string, error) {
	if strings.HasPrefix(baseDSN, "postgres://") || strings.HasPrefix(baseDSN, "postgresql://") {
		parsed, err := url.Parse(baseDSN)
		if err != nil {
			return "", fmt.Errorf("parse the DSN: %w", err)
		}
		parsed.Path = "/" + database
		return parsed.String(), nil
	}

	fields := strings.Fields(baseDSN)
	out := make([]string, 0, len(fields)+1)
	for _, field := range fields {
		if strings.HasPrefix(field, "dbname=") {
			continue
		}
		out = append(out, field)
	}
	out = append(out, "dbname="+database)
	return strings.Join(out, " "), nil
}

// migratorDSN builds the connection string of the migrator role: the
// temporary database with SET ROLE set in the startup options.
func migratorDSN(baseDSN, database string) (string, error) {
	options := "-c role=" + MigratorRole

	if strings.HasPrefix(baseDSN, "postgres://") || strings.HasPrefix(baseDSN, "postgresql://") {
		parsed, err := url.Parse(baseDSN)
		if err != nil {
			return "", fmt.Errorf("parse the DSN: %w", err)
		}
		parsed.Path = "/" + database
		query := parsed.Query()
		query.Set("options", options)
		// url.Values encodes spaces as '+', which libpq keeps literally
		// inside options; %20 is the form PostgreSQL accepts.
		parsed.RawQuery = strings.ReplaceAll(query.Encode(), "+", "%20")
		return parsed.String(), nil
	}

	// Keyword/value DSN: replace dbname and append quoted startup options.
	fields := strings.Fields(baseDSN)
	out := make([]string, 0, len(fields)+2)
	for _, field := range fields {
		if strings.HasPrefix(field, "dbname=") || strings.HasPrefix(field, "options=") {
			continue
		}
		out = append(out, field)
	}
	out = append(out, "dbname="+database, "options='"+options+"'")
	return strings.Join(out, " "), nil
}

func quote(identifier string) string {
	return pgx.Identifier{identifier}.Sanitize()
}

func randomToken() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		panic(fmt.Sprintf("observer testkit: read random bytes: %v", err))
	}
	return hex.EncodeToString(buf)
}
