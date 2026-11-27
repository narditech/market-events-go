// Package config reads process environment for the lab services.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// defaultDatabaseURL matches docker-compose. It is a local lab DSN, not a secret.
	defaultDatabaseURL = "postgres://nardi:nardi@localhost:5432/market?sslmode=disable" //#nosec G101 -- local lab DSN published in docker-compose
	// localstackAccessKey is the well-known LocalStack credential.
	localstackAccessKey = "test" //#nosec G101 -- LocalStack default credential, not a cloud secret
	// localstackSecretKey is the well-known LocalStack credential.
	localstackSecretKey = "test" //#nosec G101 -- LocalStack default credential, not a cloud secret
)

// Config is the runtime configuration for the producer and consumer.
type Config struct {
	KafkaBrokers      []string
	KafkaTopic        string
	KafkaGroup        string
	DatabaseURL       string
	S3Bucket          string
	S3Region          string
	S3Endpoint        string
	S3AccessKey       string
	S3SecretKey       string
	MetricsAddr       string
	LogLevel          string
	BatchSize         int
	BatchInterval     time.Duration
	ProducerInterval  time.Duration
	ProducerCount     int
	ProducerSeed      int64
	ProduceDuplicates bool
}

// Load reads configuration from the environment.
// An unset S3_ENDPOINT defaults to LocalStack. An explicitly empty S3_ENDPOINT
// leaves the AWS SDK on its normal endpoint.
func Load() (Config, error) {
	batchSize, err := envInt("BATCH_SIZE", 50)
	if err != nil {
		return Config{}, err
	}
	if batchSize < 1 {
		return Config{}, fmt.Errorf("BATCH_SIZE must be >= 1")
	}
	batchInterval, err := envDuration("BATCH_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	if batchInterval <= 0 {
		return Config{}, fmt.Errorf("BATCH_INTERVAL must be > 0")
	}
	producerInterval, err := envDuration("PRODUCER_INTERVAL", 250*time.Millisecond)
	if err != nil {
		return Config{}, err
	}
	if producerInterval <= 0 {
		return Config{}, fmt.Errorf("PRODUCER_INTERVAL must be > 0")
	}
	producerCount, err := envInt("PRODUCER_COUNT", 0)
	if err != nil {
		return Config{}, err
	}
	if producerCount < 0 {
		return Config{}, fmt.Errorf("PRODUCER_COUNT must be >= 0")
	}
	seed, err := envInt64("PRODUCER_SEED", 0)
	if err != nil {
		return Config{}, err
	}
	level := strings.ToLower(env("LOG_LEVEL", "info"))
	switch level {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("LOG_LEVEL must be debug, info, warn, or error")
	}

	endpoint, accessKey, secretKey := s3Credentials()
	cfg := Config{
		KafkaBrokers:      splitBrokers(env("KAFKA_BROKERS", "localhost:9092")),
		KafkaTopic:        env("KAFKA_TOPIC", "market.events"),
		KafkaGroup:        env("KAFKA_GROUP", "nardi-position-consumer"),
		DatabaseURL:       env("DATABASE_URL", defaultDatabaseURL),
		S3Bucket:          env("S3_BUCKET", "nardi-tech-lab-archive"),
		S3Region:          env("AWS_REGION", "us-east-1"),
		S3Endpoint:        endpoint,
		S3AccessKey:       accessKey,
		S3SecretKey:       secretKey,
		MetricsAddr:       os.Getenv("METRICS_ADDR"),
		LogLevel:          level,
		BatchSize:         batchSize,
		BatchInterval:     batchInterval,
		ProducerInterval:  producerInterval,
		ProducerCount:     producerCount,
		ProducerSeed:      seed,
		ProduceDuplicates: envBool("PRODUCE_DUPLICATES", false),
	}
	if len(cfg.KafkaBrokers) == 0 {
		return Config{}, fmt.Errorf("KAFKA_BROKERS must list at least one broker")
	}
	if cfg.KafkaTopic == "" {
		return Config{}, fmt.Errorf("KAFKA_TOPIC must be set")
	}
	if cfg.KafkaGroup == "" {
		return Config{}, fmt.Errorf("KAFKA_GROUP must be set")
	}
	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL must be set")
	}
	if cfg.S3Bucket == "" {
		return Config{}, fmt.Errorf("S3_BUCKET must be set")
	}
	if cfg.S3Region == "" {
		return Config{}, fmt.Errorf("AWS_REGION must be set")
	}
	return cfg, nil
}

func s3Credentials() (endpoint, accessKey, secretKey string) {
	if value, ok := os.LookupEnv("S3_ENDPOINT"); ok {
		endpoint = value
	} else {
		endpoint = "http://localhost:4566"
	}
	if endpoint == "" {
		return "", os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
	}
	return endpoint, env("AWS_ACCESS_KEY_ID", localstackAccessKey), env("AWS_SECRET_ACCESS_KEY", localstackSecretKey)
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) (int, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return parsed, nil
}

func envInt64(key string, fallback int64) (int64, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return parsed, nil
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return parsed, nil
}

func envBool(key string, fallback bool) bool {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback
	}
	switch strings.ToLower(raw) {
	case "1", "true", "yes", "y":
		return true
	case "0", "false", "no", "n":
		return false
	default:
		return fallback
	}
}

func splitBrokers(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
