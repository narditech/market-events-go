// Package main validates fictional events, updates positions, and archives batches.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/config"
	"github.com/narditech/market-events-go/internal/consume"
	"github.com/narditech/market-events-go/internal/dbschema"
	"github.com/narditech/market-events-go/internal/httpserver"
	"github.com/narditech/market-events-go/internal/kafkatopic"
	"github.com/narditech/market-events-go/internal/logging"
	"github.com/narditech/market-events-go/internal/metrics"
	"github.com/narditech/market-events-go/internal/store"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}
	log := logging.New(cfg.LogLevel)
	slog.SetDefault(log)
	if err := run(cfg, log); err != nil {
		log.Error("consumer stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	metrics.Register()

	if err := dbschema.Up(cfg.DatabaseURL); err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("postgres pool: %w", err)
	}
	defer pool.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("postgres ping: %w", err)
	}

	s3Client, err := archive.NewClient(ctx, archive.ClientConfig{
		Region:    cfg.S3Region,
		Endpoint:  cfg.S3Endpoint,
		AccessKey: cfg.S3AccessKey,
		SecretKey: cfg.S3SecretKey,
	})
	if err != nil {
		return err
	}
	if err := ensureBucket(ctx, log, s3Client, cfg.S3Bucket); err != nil {
		return err
	}

	if err := kafkatopic.Ensure(ctx, cfg.KafkaBrokers, cfg.KafkaTopic); err != nil {
		return err
	}
	st := store.New(pool)
	flusher := &archive.Flusher{
		Store:     st,
		Upload:    archive.BucketUploader{Client: s3Client, Bucket: cfg.S3Bucket},
		BatchSize: cfg.BatchSize,
		Interval:  cfg.BatchInterval,
		Log:       log,
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.KafkaBrokers,
		Topic:          cfg.KafkaTopic,
		GroupID:        cfg.KafkaGroup,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        500 * time.Millisecond,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0,
	})
	defer func() {
		if err := reader.Close(); err != nil {
			log.Error("close kafka reader", "err", err)
		}
	}()

	addr := cfg.MetricsAddr
	if addr == "" {
		addr = ":8080"
	}
	log.Info("consumer starting",
		"brokers", cfg.KafkaBrokers,
		"topic", cfg.KafkaTopic,
		"group", cfg.KafkaGroup,
		"bucket", cfg.S3Bucket,
		"batch_size", cfg.BatchSize,
		"batch_interval", cfg.BatchInterval.String(),
	)

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return httpserver.Run(ctx, addr, log) })
	group.Go(func() error { return flusher.Run(ctx) })
	group.Go(func() error {
		loop := &consume.Loop{
			Reader: reader,
			Handle: consume.NewHandler(st, log),
			Log:    log,
		}
		return loop.Run(ctx)
	})
	return group.Wait()
}

func ensureBucket(ctx context.Context, log *slog.Logger, client *s3.Client, bucket string) error {
	var err error
	for attempt := 1; attempt <= 10; attempt++ {
		err = archive.EnsureBucket(ctx, client, bucket)
		if err == nil {
			return nil
		}
		log.Warn("waiting for archive bucket", "bucket", bucket, "attempt", attempt, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return err
}
