package config

import (
	"os"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.KafkaBrokers) != 1 || cfg.KafkaBrokers[0] != "localhost:9092" {
		t.Fatalf("brokers = %#v", cfg.KafkaBrokers)
	}
	if cfg.KafkaTopic != "market.events" || cfg.KafkaGroup != "nardi-position-consumer" {
		t.Fatalf("kafka config = %s %s", cfg.KafkaTopic, cfg.KafkaGroup)
	}
	if cfg.S3Endpoint != "http://localhost:4566" || cfg.S3AccessKey != "test" || cfg.S3SecretKey != "test" {
		t.Fatalf("s3 = %s %s", cfg.S3Endpoint, cfg.S3Bucket)
	}
	if cfg.BatchSize != 50 || cfg.BatchInterval != 5*time.Second || cfg.ProducerInterval != 250*time.Millisecond {
		t.Fatalf("batch/producer = %d %s %s", cfg.BatchSize, cfg.BatchInterval, cfg.ProducerInterval)
	}
	if cfg.LogLevel != "info" || cfg.ProduceDuplicates || cfg.ProducerCount != 0 {
		t.Fatalf("flags = %+v", cfg)
	}
}

func TestLoadOverrides(t *testing.T) {
	clearEnv(t)
	t.Setenv("KAFKA_BROKERS", " kafka-a:9092, kafka-b:9092 ")
	t.Setenv("S3_ENDPOINT", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "lab-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "lab-secret")
	t.Setenv("BATCH_SIZE", "10")
	t.Setenv("PRODUCE_DUPLICATES", "true")
	t.Setenv("PRODUCER_SEED", "42")
	t.Setenv("LOG_LEVEL", "debug")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[1] != "kafka-b:9092" {
		t.Fatalf("brokers = %#v", cfg.KafkaBrokers)
	}
	if cfg.S3Endpoint != "" || cfg.S3AccessKey != "lab-key" || cfg.S3SecretKey != "lab-secret" {
		t.Fatalf("expected AWS default endpoint, got endpoint %q key %q", cfg.S3Endpoint, cfg.S3AccessKey)
	}
	if cfg.BatchSize != 10 || !cfg.ProduceDuplicates || cfg.ProducerSeed != 42 || cfg.LogLevel != "debug" {
		t.Fatalf("overrides = %+v", cfg)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	tests := []struct {
		name string
		key  string
		val  string
	}{
		{name: "batch size", key: "BATCH_SIZE", val: "0"},
		{name: "batch size text", key: "BATCH_SIZE", val: "many"},
		{name: "batch interval", key: "BATCH_INTERVAL", val: "0s"},
		{name: "producer interval", key: "PRODUCER_INTERVAL", val: "-1s"},
		{name: "producer count", key: "PRODUCER_COUNT", val: "-1"},
		{name: "log level", key: "LOG_LEVEL", val: "verbose"},
		{name: "empty brokers", key: "KAFKA_BROKERS", val: " , "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearEnv(t)
			t.Setenv(tt.key, tt.val)
			if _, err := Load(); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func clearEnv(t *testing.T) {
	t.Helper()
	keys := []string{
		"KAFKA_BROKERS", "KAFKA_TOPIC", "KAFKA_GROUP", "DATABASE_URL",
		"S3_BUCKET", "AWS_REGION", "S3_ENDPOINT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
		"METRICS_ADDR", "LOG_LEVEL", "BATCH_SIZE", "BATCH_INTERVAL", "PRODUCER_INTERVAL",
		"PRODUCER_COUNT", "PRODUCER_SEED", "PRODUCE_DUPLICATES",
	}
	for _, key := range keys {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
}
