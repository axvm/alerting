package cmd

import (
	"context"

	"github.com/spf13/cobra"

	"alertengine/app/engine"
	"alertengine/app/engine/repository"
	"alertengine/app/engine/service"
	"alertengine/app/engine/worker"
	"alertengine/app/event"
	"alertengine/app/market"
	"alertengine/app/platform/kafka"
	"alertengine/app/platform/postgres"
)

// warmupCandles is how much history a new stream indicator starts from:
// enough for smoothed indicators to settle on the API's own values.
const warmupCandles = 500

func newEngineCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "engine",
		Short: "Consume ticks and evaluate rules",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			cfg, log, err := setup("engine")
			if err != nil {
				return err
			}

			if err := cfg.CheckShard(); err != nil {
				return err
			}

			pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
			if err != nil {
				return err
			}
			defer pool.Close()

			// Of several engines each owns a share of the partitions, and
			// with them the symbols whose records land there.
			shard := kafka.Shard{Index: cfg.EngineShard, Count: cfg.EngineShards}
			partitions := shard.Partitions(cfg.EventsPartitions)
			owns := func(symbol string) bool {
				return shard.Owns(kafka.PartitionOf(event.PartitionKey(symbol), cfg.EventsPartitions))
			}

			// State and offsets were committed together, so reading both
			// here gives the state exactly as of those offsets.
			store := repository.NewStore(pool)
			rules, err := store.LoadRules(ctx, owns)
			if err != nil {
				return err
			}
			symbols, err := store.LoadSymbols(ctx, owns)
			if err != nil {
				return err
			}
			next, err := store.LoadOffsets(ctx, cfg.EventsTopic)
			if err != nil {
				return err
			}

			consumer, err := kafka.NewPartitionConsumer(cfg.KafkaBrokers, cfg.EventsTopic, partitions, next)
			if err != nil {
				return err
			}
			defer consumer.Close()

			// Without a key there is no market history: indicators on
			// market symbols then start from the engine's own candles.
			var history worker.History
			if cfg.TwelveDataAPIKey != "" {
				client := market.NewClient(cfg.TwelveDataAPIURL, cfg.TwelveDataAPIKey,
					market.NewCredits(pool, cfg.CreditsPerMinute, cfg.CreditsReserve))
				history = func(ctx context.Context, req engine.WarmRequest) ([]engine.Candle, error) {
					candles, err := client.TimeSeries(ctx, req.Symbol, req.Interval, warmupCandles, market.Interactive)
					if err != nil {
						return nil, err
					}
					out := make([]engine.Candle, len(candles))
					for i, candle := range candles {
						out[i] = engine.Candle{Start: candle.Start, Close: candle.Close}
					}
					return out, nil
				}
			} else {
				log.Warn("TWELVEDATA_API_KEY is not set: stream indicators start without market history")
			}

			log.Info("engine consuming", "topic", cfg.EventsTopic, "shard", shard.Index, "shards", shard.Count,
				"partitions", partitions, "rules", len(rules), "symbols", len(symbols))
			evaluator := service.New(rules, symbols, log, service.Options{Warm: history != nil})
			return worker.NewConsumer(consumer, evaluator, store, history, cfg.EventsTopic, log).Run(ctx)
		},
	}
}
