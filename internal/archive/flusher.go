package archive

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/narditech/market-events-go/internal/metrics"
)

// Outbox is the pending-delivery store the flusher reads.
type Outbox interface {
	Pending(ctx context.Context, limit int) ([]Pending, error)
	MarkDelivered(ctx context.Context, ids []int64, objectKey string) error
}

// Uploader stores one archive object.
type Uploader interface {
	Upload(ctx context.Context, key string, body []byte) error
}

// Flusher uploads pending outbox rows and records delivery.
type Flusher struct {
	Store     Outbox
	Upload    Uploader
	BatchSize int
	Interval  time.Duration
	Log       *slog.Logger
}

// Run flushes on Interval until ctx is cancelled, then flushes once more.
func (f *Flusher) Run(ctx context.Context) error {
	ticker := time.NewTicker(f.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			err := f.Flush(flushCtx)
			cancel()
			return err
		case <-ticker.C:
			if err := f.Flush(ctx); err != nil {
				metrics.ArchiveErrors.Inc()
				f.logger().Error("archive flush", "err", err)
			}
		}
	}
}

// Flush uploads one batch, grouped by the UTC day of the outbox row.
func (f *Flusher) Flush(ctx context.Context) error {
	if f.BatchSize < 1 {
		return fmt.Errorf("batch size must be >= 1")
	}
	pending, err := f.Store.Pending(ctx, f.BatchSize)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		return nil
	}

	groups := map[string][]Pending{}
	var order []string
	for _, row := range pending {
		day := row.CreatedAt.UTC().Format("2006-01-02")
		if _, ok := groups[day]; !ok {
			order = append(order, day)
		}
		groups[day] = append(groups[day], row)
	}

	for _, day := range order {
		batch := groups[day]
		if err := f.flushDay(ctx, day, batch); err != nil {
			return err
		}
	}
	return nil
}

func (f *Flusher) flushDay(ctx context.Context, day string, batch []Pending) error {
	payloads := make([]json.RawMessage, len(batch))
	ids := make([]int64, len(batch))
	for i, row := range batch {
		payloads[i] = row.Payload
		ids[i] = row.ID
	}
	body, err := EncodePayloads(payloads)
	if err != nil {
		return err
	}
	stamp, err := time.Parse("2006-01-02", day)
	if err != nil {
		return fmt.Errorf("archive day: %w", err)
	}
	key := fmt.Sprintf("archives/%04d/%02d/%02d/outbox-%d-%d.jsonl",
		stamp.Year(), stamp.Month(), stamp.Day(), batch[0].ID, batch[len(batch)-1].ID)
	if err := f.Upload.Upload(ctx, key, body); err != nil {
		return err
	}
	if err := f.Store.MarkDelivered(ctx, ids, key); err != nil {
		return err
	}
	metrics.ArchiveBatches.Inc()
	metrics.ArchiveEvents.Add(float64(len(batch)))
	f.logger().Info("archived batch", "key", key, "events", len(batch))
	return nil
}

func (f *Flusher) logger() *slog.Logger {
	if f.Log != nil {
		return f.Log
	}
	return slog.Default()
}
