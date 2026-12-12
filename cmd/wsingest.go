package cmd

import (
	"github.com/spf13/cobra"

	"alertengine/app/event"
	"alertengine/app/platform/kafka"
	"alertengine/app/platform/postgres"
	"alertengine/app/stream/repository"
	"alertengine/app/stream/worker"
)

func newWSIngestCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "ws-ingest",
		Short: "Read the Twelve Data WebSocket and publish ticks",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			cfg, log, err := setup("ws-ingest")
			if err != nil {
				return err
			}
			if cfg.TwelveDataAPIKey == "" {
				// Stay up rather than crash-loop: the rest of the stack
				// works without live ticks.
				log.Error("TWELVEDATA_API_KEY is not set: no live ticks will arrive; set it and restart")
				<-ctx.Done()
				return nil
			}

			pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
			if err != nil {
				return err
			}
			defer pool.Close()

			producer, err := kafka.NewProducer(cfg.KafkaBrokers, cfg.EventsTopic)
			if err != nil {
				return err
			}
			defer producer.Close()

			ingest := worker.NewIngest(cfg.TwelveDataWSURL, cfg.TwelveDataAPIKey, repository.New(pool), event.NewPublisher(producer), log)
			return ingest.Run(ctx)
		},
	}
}
