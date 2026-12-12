package cmd

import (
	"context"
	"log/slog"
	"time"

	"github.com/spf13/cobra"

	"alertengine/app/config"
	"alertengine/app/platform/kafka"
	"alertengine/app/platform/postgres"
)

func newMigrateCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "migrate",
		Short: "Apply database migrations and create the Kafka topic, then exit",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			cfg, log, err := setup("migrate")
			if err != nil {
				return err
			}

			// A pod migrates before it starts, and on a fresh cluster that
			// is before Postgres and Kafka are up: wait for them instead of
			// failing into the kubelet's restart backoff.
			return retry(ctx, waitForDeps, time.Second, func(attempt int, err error) {
				log.Warn("migrate: not done yet, trying again", "attempt", attempt, "error", err)
			}, func() error {
				return migrate(ctx, cfg, log)
			})
		},
	}
}

// waitForDeps is how long migrate keeps trying before it gives up.
const waitForDeps = 3 * time.Minute

func migrate(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	applied, err := postgres.Migrate(ctx, pool)
	if err != nil {
		return err
	}
	log.Info("migrations applied", "count", len(applied), "versions", applied)

	for _, topic := range []string{cfg.EventsTopic, cfg.RulesTopic} {
		created, err := kafka.EnsureTopic(ctx, cfg.KafkaBrokers, topic, cfg.EventsPartitions)
		if err != nil {
			return err
		}
		log.Info("topic ready", "topic", topic, "partitions", cfg.EventsPartitions, "created", created)
	}
	return nil
}

// retry calls fn until it succeeds, pausing between attempts, for at most
// limit. It returns fn's last error when the time is up, and stops at once
// when ctx ends. failed is told about every attempt that will be retried.
func retry(ctx context.Context, limit, pause time.Duration, failed func(attempt int, err error), fn func() error) error {
	deadline := time.Now().Add(limit)
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || time.Now().Add(pause).After(deadline) {
			return err
		}
		failed(attempt, err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(pause):
		}
	}
}
