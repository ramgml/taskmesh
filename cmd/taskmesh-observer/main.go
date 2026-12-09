// Command taskmesh-observer serves the observer metadata API and stores the
// observer outbox.
//
// The runtime never applies migrations: the "migrate" subcommand is the only
// way to change the observer schema, and it connects with the separate
// taskmesh_observer_migrator DSN.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/taskmesh/taskmesh/internal/buildinfo"
	"github.com/taskmesh/taskmesh/internal/logging"
	"github.com/taskmesh/taskmesh/internal/observer/app"
	"github.com/taskmesh/taskmesh/internal/observer/config"
	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
)

func main() {
	showVersion := flag.Bool("version", false, "print build information and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(buildinfo.Current())
		return
	}

	if err := run(flag.Args()); err != nil {
		fmt.Fprintf(os.Stderr, "taskmesh-observer: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return serve()
	}
	switch args[0] {
	case "serve":
		return serve()
	case "migrate":
		return migrate()
	case "admin":
		return runAdmin(args[1:], os.Stdout)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

// migrate applies the observer migrations with the migrator DSN.
func migrate() error {
	cfg, err := config.Load(config.ModeMigrate)
	if err != nil {
		return err
	}

	logger := logging.NewLogger(cfg.Logging.Level, cfg.Logging.Format, os.Stdout)

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := observerMigrate.Apply(ctx, cfg.Database.MigrateDSN); err != nil {
		return err
	}
	logger.Info("observer schema is up to date")
	return nil
}

// serve runs the public and the administrative listeners.
func serve() error {
	cfg, err := config.Load(config.ModeServe)
	if err != nil {
		return err
	}

	logger := logging.NewLogger(cfg.Logging.Level, cfg.Logging.Format, os.Stdout)

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	application, err := app.New(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer application.Close()

	if err := application.Listen(); err != nil {
		return err
	}

	logger.Info("taskmesh-observer started",
		slog.String("public_address", application.PublicAddr()),
		slog.String("admin_address", application.AdminAddr()),
		slog.String("taskmesh_schema", cfg.Database.TaskMeshSchema),
		slog.String("version", buildinfo.Version),
		slog.String("commit", buildinfo.Commit),
	)

	if err := application.Serve(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	logger.Info("taskmesh-observer stopped")
	return nil
}
