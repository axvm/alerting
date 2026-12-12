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
	if cfg.HTTPAddr != ":8080" || cfg.EventsTopic != "events" || cfg.RulesTopic != "rule-changes" || cfg.EventsPartitions != 12 {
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
		"KAFKA_BROKERS":     " a:9092, b:9092 ,",
		"EVENTS_PARTITIONS": "3",
		"LOG_LEVEL":         "debug",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "a:9092" || cfg.KafkaBrokers[1] != "b:9092" {
		t.Errorf("unexpected brokers: %v", cfg.KafkaBrokers)
	}
	if cfg.EventsPartitions != 3 || cfg.LogLevel != slog.LevelDebug {
		t.Errorf("unexpected overrides: %+v", cfg)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	cases := map[string]map[string]string{
		"zero partitions":    {"EVENTS_PARTITIONS": "0"},
		"non-numeric":        {"EVENTS_PARTITIONS": "many"},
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

func TestEngineShard(t *testing.T) {
	env := func(pairs ...string) func(string) string {
		return func(key string) string {
			for i := 0; i < len(pairs); i += 2 {
				if pairs[i] == key {
					return pairs[i+1]
				}
			}
			return ""
		}
	}

	cfg, err := load(env())
	if err != nil || cfg.EngineShards != 1 || cfg.EngineShard != 0 {
		t.Fatalf("defaults: shard %d of %d, err %v; want the only shard", cfg.EngineShard, cfg.EngineShards, err)
	}
	// A StatefulSet pod takes its shard from its ordinal.
	cfg, err = load(env("ENGINE_SHARDS", "3", "HOSTNAME", "engine-2"))
	if err != nil || cfg.EngineShards != 3 || cfg.EngineShard != 2 {
		t.Fatalf("engine-2 of 3: shard %d of %d, err %v", cfg.EngineShard, cfg.EngineShards, err)
	}
	// An explicit number wins; a name without an ordinal means shard 0.
	if cfg, _ = load(env("ENGINE_SHARDS", "3", "HOSTNAME", "engine-2", "ENGINE_SHARD", "1")); cfg.EngineShard != 1 {
		t.Fatalf("explicit ENGINE_SHARD ignored: %d", cfg.EngineShard)
	}
	if cfg, _ = load(env("ENGINE_SHARDS", "3", "HOSTNAME", "a1b2c3d4")); cfg.EngineShard != 0 {
		t.Fatalf("hostname without an ordinal: shard %d, want 0", cfg.EngineShard)
	}

	for _, bad := range [][]string{{"ENGINE_SHARDS", "0"}, {"ENGINE_SHARDS", "13"}, {"ENGINE_SHARD", "x"}} {
		if _, err := load(env(bad...)); err == nil {
			t.Errorf("%v: accepted", bad)
		}
	}

	// A pod beyond the shard count must not run as an engine: its
	// partitions would be another engine's. Other processes are not
	// engines, and their host names must not stop them from starting.
	cfg, err = load(env("ENGINE_SHARDS", "3", "HOSTNAME", "engine-3"))
	if err != nil {
		t.Fatalf("a host name alone made the configuration fail: %v", err)
	}
	if cfg.CheckShard() == nil {
		t.Fatal("engine-3 of 3 shards was allowed to run as an engine")
	}
	if cfg, _ = load(env("ENGINE_SHARDS", "3", "HOSTNAME", "engine-2")); cfg.CheckShard() != nil {
		t.Fatal("engine-2 of 3 shards was refused")
	}
}
