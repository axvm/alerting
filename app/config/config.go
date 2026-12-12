// Package config reads process configuration from the environment.
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
)

// Config holds the settings shared by every run mode.
type Config struct {
	HTTPAddr        string
	DatabaseURL     string
	KafkaBrokers    []string
	TicksTopic      string
	TicksPartitions int32
	// EvalToken is the bearer token of the eval ticks endpoint. Empty means
	// the endpoint refuses every request.
	EvalToken string
	// TwelveDataAPIKey authenticates the market data stream and REST calls.
	TwelveDataAPIKey string
	TwelveDataWSURL  string
	TwelveDataAPIURL string
	// CreditsPerMinute is the plan's limit on REST calls; CreditsReserve of
	// them are kept for calls a user is waiting on.
	CreditsPerMinute int
	CreditsReserve   int
	LogLevel         slog.Level
}

// Load reads the configuration from environment variables.
func Load() (Config, error) {
	return load(os.Getenv)
}

func load(getenv func(string) string) (Config, error) {
	get := func(key, fallback string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return fallback
	}

	cfg := Config{
		HTTPAddr:    get("HTTP_ADDR", ":8080"),
		DatabaseURL: get("DATABASE_URL", "postgres://alertengine:alertengine@localhost:55432/alertengine?sslmode=disable"),
		TicksTopic:  get("TICKS_TOPIC", "ticks"),
		EvalToken:   get("EVAL_TOKEN", ""),

		TwelveDataAPIKey: get("TWELVEDATA_API_KEY", ""),
		TwelveDataWSURL:  get("TWELVEDATA_WS_URL", "wss://ws.twelvedata.com/v1/quotes/price"),
		TwelveDataAPIURL: get("TWELVEDATA_API_URL", "https://api.twelvedata.com"),
		CreditsPerMinute: 610,
		CreditsReserve:   100,
	}

	for b := range strings.SplitSeq(get("KAFKA_BROKERS", "localhost:19092"), ",") {
		if b = strings.TrimSpace(b); b != "" {
			cfg.KafkaBrokers = append(cfg.KafkaBrokers, b)
		}
	}
	if len(cfg.KafkaBrokers) == 0 {
		return Config{}, fmt.Errorf("KAFKA_BROKERS: no brokers given")
	}

	partitions, err := strconv.ParseInt(get("TICKS_PARTITIONS", "12"), 10, 32)
	if err != nil || partitions < 1 {
		return Config{}, fmt.Errorf("TICKS_PARTITIONS: want a positive integer, got %q", getenv("TICKS_PARTITIONS"))
	}
	cfg.TicksPartitions = int32(partitions)

	if err := cfg.LogLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		return Config{}, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	return cfg, nil
}
