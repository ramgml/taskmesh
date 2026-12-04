package app

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/config"
	"github.com/taskmesh/taskmesh/internal/logging"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
)

// Runtime holds the started service components.
type Runtime struct {
	// Pool is the PostgreSQL connection pool.
	Pool *pgxpool.Pool
	// Health serves the liveness and readiness endpoints.
	Health *HealthHandler
	// Server owns the HTTP listener.
	Server *Server
	// Logger receives lifecycle events.
	Logger *slog.Logger
}

// NewRuntime validates the configuration, opens the database pool and
// prepares the HTTP server.
//
// The listener is not opened here: the caller decides when the service
// starts accepting traffic.
func NewRuntime(cfg config.Config, handler http.Handler, version string, logger *slog.Logger) (*Runtime, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("app: invalid configuration: %w", err)
	}
	if logger == nil {
		logger = logging.NewLogger(cfg.Logging.Level, cfg.Logging.Format, nil)
	}

	pool, err := postgres.Connect(context.Background(), postgres.Config{
		DSN:             cfg.Database.DSN,
		MaxConns:        cfg.Database.MaxConns,
		MinConns:        cfg.Database.MinConns,
		ConnectTimeout:  cfg.Database.ConnectTimeout,
		ApplicationName: "taskmesh-server",
	})
	if err != nil {
		return nil, fmt.Errorf("app: connect database: %w", err)
	}

	health := NewHealthHandler(pool, cfg.Database.ConnectTimeout, version)
	health.SetReady(false)

	server := &Server{
		ListenAddr:      cfg.HTTP.Addr,
		Handler:         handler,
		Logger:          logger,
		ReadTimeout:     cfg.HTTP.ReadTimeout,
		WriteTimeout:    cfg.HTTP.WriteTimeout,
		IdleTimeout:     cfg.HTTP.IdleTimeout,
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
	}

	return &Runtime{Pool: pool, Health: health, Server: server, Logger: logger}, nil
}

// Close releases the runtime resources.
func (r *Runtime) Close() {
	if r.Pool != nil {
		r.Pool.Close()
	}
}
