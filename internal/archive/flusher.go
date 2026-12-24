package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/narditech/market-events-go/internal/metrics"
)

// Outbox is the pending-delivery store the flusher reads.
type Outbox interface {
	Pending(ctx context.Context, limit int) ([]Pending, error)
	MarkDelivered(ctx context.Context, ids []int64, objectKey string) error
	Release(ctx context.Context, ids []int64) error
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

// Flush claims one batch, uploads it grouped by the UTC day of the outbox row,
// and records delivery. A failed upload or delivery mark releases the remaining
// claim so another flusher does not have to wait for the lease.
func (f *Flusher) Flush(ctx context.Context) (err error) {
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

	claimed := make([]int64, len(pending))
	for i, row := range pending {
		claimed[i] = row.ID
	}
	defer func() {
		if err == nil || len(claimed) == 0 {
			return
		}
		if relErr := f.Store.Release(context.WithoutCancel(ctx), claimed); relErr != nil {
			err = errors.Join(err, fmt.Errorf("release claim: %w", relErr))
		}
	}()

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
		if flushErr := f.flushDay(ctx, day, batch); flushErr != nil {
			return flushErr
		}
		claimed = dropIDs(claimed, batch)
	}
	return nil
}

func dropIDs(claimed []int64, batch []Pending) []int64 {
	drop := map[int64]struct{}{}
	for _, row := range batch {
		drop[row.ID] = struct{}{}
	}
	kept := claimed[:0]
	for _, id := range claimed {
		if _, ok := drop[id]; !ok {
			kept = append(kept, id)
		}
	}
	return kept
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
