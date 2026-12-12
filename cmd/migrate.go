package cmd

import (
	"github.com/spf13/cobra"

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
		},
	}
}
