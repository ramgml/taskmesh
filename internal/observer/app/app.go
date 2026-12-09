// Package app wires the taskmesh-observer process.
//
// The runtime opens one pool for both the TaskMesh views and the observer
// outbox (OBS-012e), verifies the embedded migration version and serves the
// public and the administrative listeners. The runtime never applies
// migrations.
package app

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	tserver "github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/observer/config"
	"github.com/taskmesh/taskmesh/internal/observer/httpapi"
	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
)

// App owns the pool and the two HTTP listeners of the observer.
type App struct {
	pool   *pgxpool.Pool
	public *tserver.Server
	admin  *tserver.Server
}

// New connects the database, verifies the schema version and builds the
// handlers.
//
// A schema version mismatch is a startup error: the runtime never migrates
// and never serves a schema it does not understand.
func New(ctx context.Context, cfg config.Config, logger *slog.Logger) (*App, error) {
	pool, err := postgres.Connect(ctx, postgres.Config{
		DSN:             cfg.Database.DSN,
		MaxConns:        cfg.Database.MaxConns,
		MinConns:        cfg.Database.MinConns,
		ConnectTimeout:  cfg.Database.ConnectTimeout,
		ApplicationName: "taskmesh-observer",
	})
	if err != nil {
		return nil, err
	}

	if err := observerMigrate.CheckVersion(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("observer: %w", err)
	}

	readiness := httpapi.Readiness{
		Pool:           pool,
		TaskMeshSchema: cfg.Database.TaskMeshSchema,
		Timeout:        cfg.Database.ConnectTimeout,
	}

	public := &tserver.Server{
		ListenAddr:      cfg.HTTP.Addr,
		Handler:         httpapi.NewPublicHandler(),
		Logger:          logger,
		ReadTimeout:     cfg.HTTP.ReadTimeout,
		WriteTimeout:    cfg.HTTP.WriteTimeout,
		IdleTimeout:     cfg.HTTP.IdleTimeout,
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
	}
	admin := &tserver.Server{
		ListenAddr:      cfg.HTTP.AdminAddr,
		Handler:         httpapi.NewReadyHandler(readiness),
		Logger:          logger,
		ReadTimeout:     cfg.HTTP.ReadTimeout,
		WriteTimeout:    cfg.HTTP.WriteTimeout,
		IdleTimeout:     cfg.HTTP.IdleTimeout,
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
	}

	return &App{pool: pool, public: public, admin: admin}, nil
}

// Listen opens both listeners. The public listener is opened first.
func (a *App) Listen() error {
	if err := a.public.Listen(); err != nil {
		return err
	}
	if err := a.admin.Listen(); err != nil {
		return err
	}
	return nil
}

// PublicAddr returns the bound public address.
func (a *App) PublicAddr() string {
	return a.public.BoundAddr()
}

// AdminAddr returns the bound administrative address.
func (a *App) AdminAddr() string {
	return a.admin.BoundAddr()
}

// Serve runs both listeners until the context is cancelled or one of them
// fails.
func (a *App) Serve(ctx context.Context) error {
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make(chan error, 2)
	go func() { results <- a.public.Serve(serveCtx) }()
	go func() { results <- a.admin.Serve(serveCtx) }()

	var firstErr error
	for range 2 {
		if err := <-results; err != nil && firstErr == nil {
			firstErr = err
			// Stop the sibling listener as well: a failed server must not
			// keep the process half alive.
			cancel()
		}
	}
	return firstErr
}

// Close releases the database pool.
func (a *App) Close() {
	if a.pool != nil {
		a.pool.Close()
	}
}
