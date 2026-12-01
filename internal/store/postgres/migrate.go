package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/taskmesh/taskmesh/migrations"
)

// Migrate applies the pending migrations of the schema.
//
// The migration is the only way to create the schema: the operator never
// writes SQL by hand (SPEC §22).
func Migrate(ctx context.Context, dsn string) error {
	if dsn == "" {
		return fmt.Errorf("postgres: the connection string must not be empty")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("postgres: open the database: %w", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("postgres: ping the database: %w", err)
	}

	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS,
		goose.WithVerbose(false))
	if err != nil {
		return fmt.Errorf("postgres: create the migration provider: %w", err)
	}
	defer func() { _ = provider.Close() }()

	results, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("postgres: apply the migrations: %w", err)
	}
	for _, result := range results {
		if result.Source != nil {
			fmt.Printf("applied %s\n", result.Source.Path)
		}
	}
	return nil
}

// ensure the driver is registered.
var _ = stdlib.GetDefaultDriver
