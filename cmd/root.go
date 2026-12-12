// Package cmd wires the run modes. Each mode is a cobra command that builds
// its dependencies and hands control to a worker or server.
package cmd

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"alertengine/app/config"
)

// Execute runs the command line and returns the process exit code.
func Execute() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	root := &cobra.Command{
		Use:           "alertengine",
		Short:         "Alert engine: rules over market data, one alert per firing",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(newAPICommand(), newEngineCommand(), newWSIngestCommand(), newDailyCommand(), newMigrateCommand())

	if err := root.ExecuteContext(ctx); err != nil {
		slog.Error("command failed", "error", err)
		return 1
	}
	return 0
}

// setup loads the configuration and returns a logger tagged with the run mode.
func setup(service string) (config.Config, *slog.Logger, error) {
	cfg, err := config.Load()
	if err != nil {
		return config.Config{}, nil, err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).With("service", service)
	slog.SetDefault(log)
	return cfg, log, nil
}
