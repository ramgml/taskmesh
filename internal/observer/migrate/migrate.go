// Package migrate applies and checks the observer schema migrations.
//
// The observer schema is owned by the taskmesh_observer_migrator role and has
// its own goose version table, goose_observer_version, inside the same schema.
// The runtime never runs DDL: it starts only when CheckVersion reports that the
// database schema matches the migrations embedded in the binary.
package migrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	observermigrations "github.com/taskmesh/taskmesh/observer/migrations"
)

const (
	// Schema is the schema owned by the observer migrations.
	Schema = "observer"
	// VersionTable is the goose version table of the observer schema.
	VersionTable = "observer.goose_observer_version"
)

var (
	// ErrSchemaNotMigrated reports that the version table is absent.
	ErrSchemaNotMigrated = errors.New("observer schema is not migrated")
	// ErrSchemaVersionMismatch reports that the applied schema version does
	// not match the migration set of the binary.
	ErrSchemaVersionMismatch = errors.New("observer schema version mismatch")
)

// Apply applies the pending observer migrations.
//
// The DSN must belong to the taskmesh_observer_migrator role: the schema and
// its tables are created under that role. The schema is created before the
// goose provider starts because the provider keeps its version table inside
// observer.goose_observer_version and needs the schema to exist first.
func Apply(ctx context.Context, dsn string) error {
	if strings.TrimSpace(dsn) == "" {
		return errors.New("observer/migrate: the connection string must not be empty")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("observer/migrate: open the database: %w", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("observer/migrate: ping the database: %w", err)
	}

	if _, err := db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+Schema); err != nil {
		return fmt.Errorf("observer/migrate: create the %s schema: %w", Schema, err)
	}

	provider, err := goose.NewProvider(goose.DialectPostgres, db, observermigrations.FS,
		goose.WithTableName(VersionTable),
		goose.WithVerbose(false))
	if err != nil {
		return fmt.Errorf("observer/migrate: create the migration provider: %w", err)
	}
	defer func() { _ = provider.Close() }()

	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("observer/migrate: apply the migrations: %w", err)
	}
	return nil
}

// CurrentVersion returns the applied observer schema version.
//
// A missing version table or schema is returned as an error that wraps
// ErrSchemaNotMigrated by CheckVersion; CurrentVersion itself keeps the raw
// PostgreSQL error.
func CurrentVersion(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	if pool == nil {
		return 0, errors.New("observer/migrate: the connection pool is nil")
	}

	var version int64
	err := pool.QueryRow(ctx,
		"SELECT COALESCE(max(version_id), 0) FROM "+VersionTable+" WHERE is_applied").
		Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("observer/migrate: read the schema version: %w", err)
	}
	return version, nil
}

// ExpectedVersion returns the highest migration version embedded in the
// binary.
func ExpectedVersion() (int64, error) {
	entries, err := fs.ReadDir(observermigrations.FS, observermigrations.Dir)
	if err != nil {
		return 0, fmt.Errorf("observer/migrate: list the embedded migrations: %w", err)
	}

	expected := int64(-1)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		prefix, _, ok := strings.Cut(entry.Name(), "_")
		if !ok {
			return 0, fmt.Errorf("observer/migrate: migration %q has no version prefix", entry.Name())
		}
		version, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("observer/migrate: migration %q has an invalid version: %w",
				entry.Name(), err)
		}
		if version > expected {
			expected = version
		}
	}
	if expected < 0 {
		return 0, errors.New("observer/migrate: no embedded migrations found")
	}
	return expected, nil
}

// CheckVersion verifies that the database schema matches the embedded
// migration set.
//
// The check never applies a migration: an absent schema and a stale or newer
// schema are startup errors that name the operator action.
func CheckVersion(ctx context.Context, pool *pgxpool.Pool) error {
	current, err := CurrentVersion(ctx, pool)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "3F000") {
			return fmt.Errorf("%w: the version table %s does not exist; run \"taskmesh-observer migrate\"",
				ErrSchemaNotMigrated, VersionTable)
		}
		return err
	}

	expected, err := ExpectedVersion()
	if err != nil {
		return err
	}
	if current != expected {
		return fmt.Errorf("%w: the database reports version %d, the binary expects %d; run \"taskmesh-observer migrate\"",
			ErrSchemaVersionMismatch, current, expected)
	}
	return nil
}

// ensure the database/sql driver is registered.
var _ = stdlib.GetDefaultDriver
