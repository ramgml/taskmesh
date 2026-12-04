// Package postgres provides the PostgreSQL connection layer of TaskMesh.
//
// The pool is the only component that owns database connections; all
// transactional logic lives in the repositories and the service layer.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Config describes how to reach the PostgreSQL instance.
type Config struct {
	// DSN is the libpq/pgx connection string.
	DSN string
	// MaxConns bounds the pool size. Zero means the pgx default.
	MaxConns int32
	// MinConns is the minimum number of pooled connections.
	MinConns int32
	// ConnectTimeout bounds the initial connection attempt.
	ConnectTimeout time.Duration
	// SearchPath is an optional schema search path applied to every
	// connection of the pool.
	SearchPath string
	// ApplicationName is reported to PostgreSQL for diagnostics.
	ApplicationName string
}

// ErrEmptyDSN is returned when the configuration has no DSN.
var ErrEmptyDSN = errors.New("postgres: DSN must not be empty")

// Connect opens a connection pool and verifies connectivity.
func Connect(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
	if cfg.DSN == "" {
		return nil, ErrEmptyDSN
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres: parse DSN: %w", err)
	}
	if cfg.MaxConns > 0 {
		poolCfg.MaxConns = cfg.MaxConns
	}
	if cfg.MinConns > 0 {
		poolCfg.MinConns = cfg.MinConns
	}
	if cfg.ConnectTimeout > 0 {
		poolCfg.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	}
	if cfg.ApplicationName != "" {
		poolCfg.ConnConfig.RuntimeParams["application_name"] = cfg.ApplicationName
	}
	if cfg.SearchPath != "" {
		poolCfg.ConnConfig.RuntimeParams["search_path"] = cfg.SearchPath
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: create pool: %w", err)
	}

	pingCtx := ctx
	if cfg.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		pingCtx, cancel = context.WithTimeout(ctx, cfg.ConnectTimeout)
		defer cancel()
	}
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping: %w", err)
	}
	return pool, nil
}

// TxOptions returns transaction options with a deterministic isolation level.
// Every TaskMesh mutation runs in a read committed transaction; ordering is
// enforced by row locks, not by serializable retries.
func TxOptions() pgx.TxOptions {
	return pgx.TxOptions{IsoLevel: pgx.ReadCommitted}
}

// DBTime returns the current server time of the database.
//
// TaskMesh MUST use database time for lease and availability decisions
// (SPEC §14 LEASE-001); client clocks are never trusted.
func DBTime(ctx context.Context, pool *pgxpool.Pool) (time.Time, error) {
	var now time.Time
	if err := pool.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("postgres: read db time: %w", err)
	}
	return now, nil
}
