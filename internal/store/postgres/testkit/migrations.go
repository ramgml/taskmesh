package testkit

import (
	"database/sql"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// applyMigrations applies goose migrations from the given filesystem and
// directory to the test schema.
//
// The provider API is used instead of the global goose registry so that
// parallel test packages never share migration state.
func applyMigrations(pool *pgxpool.Pool, fsys fs.FS, dir string) error {
	connConfig := pool.Config().ConnConfig.Copy()
	sqlDB := stdlib.OpenDB(*connConfig)
	defer sqlDB.Close()

	if dir != "" && dir != "." {
		// The provider reads migrations from the root of fsys; a sub
		// directory is exposed through fs.Sub so that callers may keep
		// unrelated files next to the migrations.
		sub, err := fs.Sub(fsys, dir)
		if err != nil {
			return fmt.Errorf("testkit: open migration dir %q: %w", dir, err)
		}
		fsys = sub
	}

	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, fsys,
		goose.WithDisableGlobalRegistry(true),
		goose.WithLogger(goose.NopLogger()),
	)
	if err != nil {
		return fmt.Errorf("testkit: create migration provider: %w", err)
	}
	defer provider.Close()

	if _, err := provider.Up(ctxBackground()); err != nil {
		return fmt.Errorf("testkit: apply migrations: %w", err)
	}
	return nil
}

// OpenSQLDB exposes the harness pool as a database/sql handle.
//
// It exists for libraries that only speak database/sql, such as the goose
// migration provider.
func OpenSQLDB(pool *pgxpool.Pool) *sql.DB {
	connConfig := pool.Config().ConnConfig.Copy()
	return stdlib.OpenDB(*connConfig)
}
