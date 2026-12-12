package cmd

import (
	"github.com/spf13/cobra"

	dailyrepository "alertengine/app/daily/repository"
	dailyservice "alertengine/app/daily/service"
	dailyworker "alertengine/app/daily/worker"
	enginerepository "alertengine/app/engine/repository"
	"alertengine/app/market"
	"alertengine/app/platform/postgres"
	rulerepository "alertengine/app/rule/repository"
)

func newDailyCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "daily",
		Short: "Refresh daily candles and fundamentals and evaluate daily rules",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			cfg, log, err := setup("daily")
			if err != nil {
				return err
			}
			if cfg.TwelveDataAPIKey == "" {
				log.Error("TWELVEDATA_API_KEY is not set: no daily data, idling until shutdown")
				<-ctx.Done()
				return nil
			}

			pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
			if err != nil {
				return err
			}
			defer pool.Close()

			client := market.NewClient(cfg.TwelveDataAPIURL, cfg.TwelveDataAPIKey,
				market.NewCredits(pool, cfg.CreditsPerMinute, cfg.CreditsReserve))
			store := dailyrepository.New(pool)
			data := dailyservice.New(rulerepository.New(pool), client, store)

			log.Info("daily worker running")
			return dailyworker.New(store, data, client, enginerepository.NewStore(pool), log).Run(ctx)
		},
	}
}
