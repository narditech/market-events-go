// Package main publishes fictional price, fill, and position events.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"

	"github.com/narditech/market-events-go/internal/config"
	"github.com/narditech/market-events-go/internal/event"
	"github.com/narditech/market-events-go/internal/httpserver"
	"github.com/narditech/market-events-go/internal/kafkatopic"
	"github.com/narditech/market-events-go/internal/logging"
	"github.com/narditech/market-events-go/internal/metrics"
	"github.com/narditech/market-events-go/internal/publish"
	"github.com/narditech/market-events-go/internal/sim"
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
		log.Error("producer stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	metrics.Register()

	addr := cfg.MetricsAddr
	if addr == "" {
		addr = ":8081"
	}
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return httpserver.Run(ctx, addr, log) })
	group.Go(func() error {
		err := produce(ctx, cfg, log)
		stop()
		return err
	})
	return group.Wait()
}

func produce(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.KafkaBrokers...),
		Topic:                  cfg.KafkaTopic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		BatchSize:              1,
		BatchTimeout:           10 * time.Millisecond,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			log.Error("close kafka writer", "err", err)
		}
	}()

	if err := kafkatopic.Ensure(ctx, cfg.KafkaBrokers, cfg.KafkaTopic); err != nil {
		return err
	}
	generator := sim.New(cfg.ProducerSeed)
	log.Info("producer starting",
		"seed", generator.Seed(),
		"brokers", cfg.KafkaBrokers,
		"topic", cfg.KafkaTopic,
		"interval", cfg.ProducerInterval.String(),
		"count", cfg.ProducerCount,
		"duplicates", cfg.ProduceDuplicates,
	)

	ticker := time.NewTicker(cfg.ProducerInterval)
	defer ticker.Stop()

	var previous event.Event
	published := 0
	for {
		if cfg.ProducerCount > 0 && published >= cfg.ProducerCount {
			log.Info("producer reached count", "count", published)
			return nil
		}
		ev := sim.SelectPublish(published+1, 5, cfg.ProduceDuplicates, previous, generator.Next())
		if err := publishRetry(ctx, writer, ev); err != nil {
			if ctx.Err() != nil {
				log.Info("producer shutting down", "published", published)
				return nil
			}
			return err
		}
		metrics.EventsProduced.WithLabelValues(string(ev.Type)).Inc()
		if ev.ID != previous.ID {
			previous = ev
		}
		published++
		log.Debug("published", "event_id", ev.ID, "type", ev.Type, "instrument", ev.Instrument)
		if cfg.ProducerCount > 0 && published >= cfg.ProducerCount {
			log.Info("producer reached count", "count", published)
			return nil
		}
		select {
		case <-ctx.Done():
			log.Info("producer shutting down", "published", published)
			return nil
		case <-ticker.C:
		}
	}
}

func publishRetry(ctx context.Context, writer *kafka.Writer, ev event.Event) error {
	var err error
	for attempt := 1; attempt <= 8; attempt++ {
		err = publish.Publish(ctx, writer, ev)
		if err == nil || ctx.Err() != nil || !kafkatopic.Unknown(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(300 * time.Millisecond):
		}
	}
	return err
}
