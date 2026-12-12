package cmd

import (
	"context"
	"errors"
	"time"

	"github.com/spf13/cobra"

	alertcontroller "alertengine/app/alert/controller"
	alertrepository "alertengine/app/alert/repository"
	dailycontroller "alertengine/app/daily/controller"
	dailyrepository "alertengine/app/daily/repository"
	dailyservice "alertengine/app/daily/service"
	"alertengine/app/event"
	health "alertengine/app/health/controller"
	"alertengine/app/market"
	"alertengine/app/platform/httpserver"
	"alertengine/app/platform/kafka"
	"alertengine/app/platform/postgres"
	rulecontroller "alertengine/app/rule/controller"
	rulerepository "alertengine/app/rule/repository"
	ruleservice "alertengine/app/rule/service"
	tickcontroller "alertengine/app/tick/controller"
	tickrepository "alertengine/app/tick/repository"
	tickservice "alertengine/app/tick/service"
	uicontroller "alertengine/app/ui/controller"
)

// evalTicksWait is how long POST /eval/ticks waits for the engine to commit.
const evalTicksWait = 15 * time.Second

func newAPICommand() *cobra.Command {
	return &cobra.Command{
		Use:   "api",
		Short: "Serve the HTTP API",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			cfg, log, err := setup("api")
			if err != nil {
				return err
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
			publisher := event.NewPublisher(producer).MirrorRuleChanges(cfg.RulesTopic)

			if cfg.EvalToken == "" {
				log.Warn("EVAL_TOKEN is not set: POST /eval/ticks accepts requests without a token")
			}

			if cfg.TwelveDataAPIKey == "" {
				log.Warn("TWELVEDATA_API_KEY is not set: backtests answer 503")
			}
			rules := rulerepository.New(pool)
			marketClient := market.NewClient(cfg.TwelveDataAPIURL, cfg.TwelveDataAPIKey,
				market.NewCredits(pool, cfg.CreditsPerMinute, cfg.CreditsReserve))

			router := httpserver.NewRouter(log)
			health.New(map[string]health.Pinger{"postgres": pool, "kafka": producer}).Register(router)
			rulecontroller.New(ruleservice.New(rules, publisher, log).CheckSymbols(marketSymbols{marketClient})).Register(router)
			dailycontroller.New(dailyservice.New(rules, marketClient, dailyrepository.New(pool))).Register(router)
			alertcontroller.New(alertrepository.New(pool)).Register(router)
			tickcontroller.New(tickservice.New(publisher, tickrepository.New(pool), evalTicksWait), cfg.EvalToken).Register(router)
			uicontroller.New().Register(router)

			return httpserver.Run(ctx, cfg.HTTPAddr, router, log)
		},
	}
}

// marketSymbols checks rule symbols against Twelve Data.
type marketSymbols struct {
	client *market.Client
}

// Canonical returns the symbol with its exchange as the market spells them.
func (m marketSymbols) Canonical(ctx context.Context, symbol string) (string, error) {
	found, err := m.client.Instrument(ctx, symbol, market.Interactive)
	switch {
	case errors.Is(err, market.ErrNoAPIKey):
		return "", ruleservice.ErrSymbolsUnchecked
	case market.IsRequestError(err):
		return "", ruleservice.ErrUnknownSymbol
	case err != nil:
		return "", err
	case found.Exchange == "":
		return found.Symbol, nil
	}
	return found.Symbol + ":" + found.Exchange, nil
}
