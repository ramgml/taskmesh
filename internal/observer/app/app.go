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
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	tserver "github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/config"
	"github.com/taskmesh/taskmesh/internal/observer/dispatch"
	"github.com/taskmesh/taskmesh/internal/observer/httpapi"
	obsmetrics "github.com/taskmesh/taskmesh/internal/observer/metrics"
	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
	"github.com/taskmesh/taskmesh/internal/observer/reconcile"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
)

// App owns the pool and the two HTTP listeners of the observer.
type App struct {
	pool         *pgxpool.Pool
	public       *tserver.Server
	admin        *tserver.Server
	poller       *reconcile.Engine
	metrics      *obsmetrics.Metrics
	pollInterval time.Duration
	logger       *slog.Logger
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
	metrics := obsmetrics.New(pool, cfg.Database.TaskMeshSchema, cfg.Database.ConnectTimeout)

	authStore := auth.NewStore(pool).WithLogger(logger)
	apiStore := obspostgres.NewAPI(pool, cfg.Database.TaskMeshSchema)
	dispatchStore := dispatch.New(obspostgres.NewDispatch(pool, cfg.Database.TaskMeshSchema),
		dispatch.Options{TTL: cfg.ClaimTTL})
	materializer := snapshots.New(pool, snapshots.Options{
		TTL:    cfg.SnapshotTTL,
		Schema: cfg.Database.TaskMeshSchema,
		Enrich: apiStore.Enrich,
	})
	burst := cfg.API.RateLimitPerMinute / 10
	if burst < 1 {
		burst = 1
	}
	limiter := ratelimit.New(cfg.API.RateLimitPerMinute, burst)
	ipBurst := cfg.API.IPRateLimitPerMinute / 10
	if ipBurst < 1 {
		ipBurst = 1
	}
	ipLimiter := ratelimit.New(cfg.API.IPRateLimitPerMinute, ipBurst)

	public := &tserver.Server{
		ListenAddr: cfg.HTTP.Addr,
		Handler: httpapi.NewPublicHandler(httpapi.PublicOptions{
			Auth:          authStore,
			Snapshots:     materializer,
			Deliveries:    apiStore,
			Dispatches:    dispatchStore,
			RateLimiter:   limiter,
			IPRateLimiter: ipLimiter,
			BodyLimit:     cfg.API.BodyLimitBytes,
			Logger:        logger,
			Metrics:       metrics,
		}),
		Logger:          logger,
		ReadTimeout:     cfg.HTTP.ReadTimeout,
		WriteTimeout:    cfg.HTTP.WriteTimeout,
		IdleTimeout:     cfg.HTTP.IdleTimeout,
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
	}
	admin := &tserver.Server{
		ListenAddr:      cfg.HTTP.AdminAddr,
		Handler:         httpapi.NewAdminHandler(readiness, metrics.Handler()),
		Logger:          logger,
		ReadTimeout:     cfg.HTTP.ReadTimeout,
		WriteTimeout:    cfg.HTTP.WriteTimeout,
		IdleTimeout:     cfg.HTTP.IdleTimeout,
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
	}

	poller := reconcile.New(pool, reconcile.Options{
		Schema:    cfg.Database.TaskMeshSchema,
		BatchSize: cfg.Poll.Batch,
		Logger:    logger,
	})

	return &App{
		pool:         pool,
		public:       public,
		admin:        admin,
		poller:       poller,
		metrics:      metrics,
		pollInterval: cfg.Poll.Interval,
		logger:       logger,
	}, nil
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
// fails. The background reconcile loop runs alongside them.
func (a *App) Serve(ctx context.Context) error {
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	go a.reconcileLoop(serveCtx)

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

// reconcileLoop runs the initial reconciliation and then the periodic poll.
// A poll error is logged and never stops the service.
func (a *App) reconcileLoop(ctx context.Context) {
	if a.poller == nil {
		return
	}
	a.pollOnce(ctx)

	interval := a.pollInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.pollOnce(ctx)
		}
	}
}

func (a *App) pollOnce(ctx context.Context) {
	if a.poller == nil {
		return
	}
	started := time.Now()
	result, err := a.poller.Poll(ctx)
	if a.metrics != nil {
		a.metrics.ObservePollDuration(time.Since(started))
	}
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		a.logger.Warn("observer: poll failed", slog.Any("error", err))
		return
	}
	if result.Events > 0 || result.Deliveries > 0 || result.Superseded > 0 || result.Recovered {
		a.logger.Info("observer: poll completed",
			slog.Int("batches", result.Batches),
			slog.Int("records", result.Records),
			slog.Int("events", result.Events),
			slog.Int("deliveries", result.Deliveries),
			slog.Int("superseded", result.Superseded),
			slog.Bool("recovered", result.Recovered))
	}
}

// Close releases the database pool.
func (a *App) Close() {
	if a.pool != nil {
		a.pool.Close()
	}
}
