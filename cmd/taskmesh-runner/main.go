// Command taskmesh-runner is the managed runner of TaskMesh.
//
// The runner takes managed tasks from the server and executes them in an
// isolated workspace. It is the only client that claims tasks with the
// execution policy "managed": the server verifies the capability
// "managed_execution" before it hands a run over (SPEC §17 EXEC-002).
//
// The runner guarantees:
//
//   - an independent heartbeat, so a slow task keeps its lease;
//   - a separate process group per run, so the whole tree is stopped;
//   - an isolated workspace per run, optionally sandboxed with bubblewrap;
//   - the result is reported to the server before the workspace is removed.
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
	"github.com/taskmesh/taskmesh/internal/runner"
)

func main() {
	var (
		configPath  = flag.String("config", "", "path to the configuration file")
		showVersion = flag.Bool("version", false, "print build information and exit")
		once        = flag.Bool("once", false, "process a single task and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Println(buildinfo.Current())
		return
	}

	cfg, err := runner.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "taskmesh-runner: %v\n", err)
		os.Exit(1)
	}

	level := slog.LevelInfo
	if cfg.Debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	agent := runner.New(cfg, logger)

	if *once {
		if err := agent.RunOnce(ctx); err != nil {
			logger.Error("the task failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		return
	}

	if err := agent.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("the runner stopped", slog.String("error", err.Error()))
		os.Exit(1)
	}
}
