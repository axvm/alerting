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
	HTTPAddr     string
	DatabaseURL  string
	KafkaBrokers []string
	// EventsTopic is the feed the engine processes: every tick and every
	// rule change of a symbol, in one order. RulesTopic carries a copy of
	// the rule changes alone, for readers that do not want the ticks.
	EventsTopic      string
	RulesTopic       string
	EventsPartitions int32
	// EvalToken is the bearer token of the eval ticks endpoint. Empty means
	// the endpoint refuses every request.
	EvalToken string
	// TwelveDataAPIKey authenticates the market data stream and REST calls.
	TwelveDataAPIKey string
	TwelveDataWSURL  string
	TwelveDataAPIURL string
	// EngineShards is how many engines share the events topic, and
	// EngineShard is which of them this process is, counted from zero.
	EngineShards int32
	EngineShard  int32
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
		EventsTopic: get("EVENTS_TOPIC", "events"),
		RulesTopic:  get("RULES_TOPIC", "rule-changes"),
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

	partitions, err := strconv.ParseInt(get("EVENTS_PARTITIONS", "12"), 10, 32)
	if err != nil || partitions < 1 {
		return Config{}, fmt.Errorf("EVENTS_PARTITIONS: want a positive integer, got %q", getenv("EVENTS_PARTITIONS"))
	}
	cfg.EventsPartitions = int32(partitions)

	shards, err := strconv.ParseInt(get("ENGINE_SHARDS", "1"), 10, 32)
	if err != nil || shards < 1 || shards > partitions {
		return Config{}, fmt.Errorf("ENGINE_SHARDS: want an integer from 1 to EVENTS_PARTITIONS (%d), got %q", partitions, getenv("ENGINE_SHARDS"))
	}
	// In a StatefulSet the pod name ends in the pod's ordinal, engine-2,
	// which serves as the shard number unless one is given.
	shard, err := strconv.ParseInt(get("ENGINE_SHARD", ordinal(getenv("HOSTNAME"))), 10, 32)
	if err != nil {
		return Config{}, fmt.Errorf("ENGINE_SHARD: want an integer, got %q", getenv("ENGINE_SHARD"))
	}
	cfg.EngineShards, cfg.EngineShard = int32(shards), int32(shard)

	if err := cfg.LogLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		return Config{}, fmt.Errorf("LOG_LEVEL: %w", err)
	}
	return cfg, nil
}

// CheckShard reports whether this process can run as an engine: its shard
// number must be one of the shards. Only the engine calls it, as other
// processes have host names that mean nothing here.
func (c Config) CheckShard() error {
	if c.EngineShard < 0 || c.EngineShard >= c.EngineShards {
		return fmt.Errorf("engine shard %d is not one of the %d shards (ENGINE_SHARD, or the ordinal in HOSTNAME, must be 0 to %d)",
			c.EngineShard, c.EngineShards, c.EngineShards-1)
	}
	return nil
}

// ordinal returns the number a StatefulSet pod name ends in, or "0" when the
// name has none.
func ordinal(hostname string) string {
	if i := strings.LastIndexByte(hostname, '-'); i >= 0 {
		if _, err := strconv.ParseUint(hostname[i+1:], 10, 31); err == nil {
			return hostname[i+1:]
		}
	}
	return "0"
}
