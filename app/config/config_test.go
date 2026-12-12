package config

import (
	"log/slog"
	"testing"
)

func env(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := load(env(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.TicksTopic != "ticks" || cfg.TicksPartitions != 12 {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
	if len(cfg.KafkaBrokers) != 1 || cfg.KafkaBrokers[0] != "localhost:19092" {
		t.Errorf("unexpected brokers: %v", cfg.KafkaBrokers)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("unexpected log level: %v", cfg.LogLevel)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := load(env(map[string]string{
		"KAFKA_BROKERS":    " a:9092, b:9092 ,",
		"TICKS_PARTITIONS": "3",
		"LOG_LEVEL":        "debug",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "a:9092" || cfg.KafkaBrokers[1] != "b:9092" {
		t.Errorf("unexpected brokers: %v", cfg.KafkaBrokers)
	}
	if cfg.TicksPartitions != 3 || cfg.LogLevel != slog.LevelDebug {
		t.Errorf("unexpected overrides: %+v", cfg)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	cases := map[string]map[string]string{
		"zero partitions":    {"TICKS_PARTITIONS": "0"},
		"non-numeric":        {"TICKS_PARTITIONS": "many"},
		"unknown log level":  {"LOG_LEVEL": "loud"},
		"only empty brokers": {"KAFKA_BROKERS": " , "},
	}
	for name, values := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := load(env(values)); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}
