// Package consume reads the lab topic and records accepted events.
package consume

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"github.com/narditech/market-events-go/internal/event"
	"github.com/narditech/market-events-go/internal/metrics"
	"github.com/narditech/market-events-go/internal/store"
)

// Recorder persists one validated event.
type Recorder interface {
	Record(ctx context.Context, e event.Event) (store.Result, error)
}

// NewHandler returns the per-message function used by the consumer loop.
// Invalid JSON and events that fail validation are skipped so one bad record
// does not block the partition. Store errors are returned so the offset stays
// uncommitted.
func NewHandler(recorder Recorder, log *slog.Logger) func(context.Context, kafka.Message) error {
	return func(ctx context.Context, msg kafka.Message) error {
		timer := prometheus.NewTimer(metrics.ProcessingSeconds)
		defer timer.ObserveDuration()

		var e event.Event
		if err := json.Unmarshal(msg.Value, &e); err != nil {
			metrics.EventsConsumed.WithLabelValues("unknown", "invalid").Inc()
			log.Warn("skipping invalid json", "err", err, "partition", msg.Partition, "offset", msg.Offset, "payload_prefix", prefix(msg.Value))
			return nil
		}
		if err := event.Validate(e); err != nil {
			metrics.EventsConsumed.WithLabelValues(typeLabel(e.Type), "invalid").Inc()
			log.Warn("skipping invalid event", "err", err, "event_id", e.ID, "partition", msg.Partition, "offset", msg.Offset)
			return nil
		}
		result, err := recorder.Record(ctx, e)
		if err != nil {
			metrics.EventsConsumed.WithLabelValues(string(e.Type), "error").Inc()
			return err
		}
		if result.Duplicate {
			metrics.EventsConsumed.WithLabelValues(string(e.Type), "duplicate").Inc()
			log.Info("duplicate event ignored", "event_id", e.ID)
			return nil
		}
		metrics.EventsConsumed.WithLabelValues(string(e.Type), "accepted").Inc()
		log.Debug("event accepted", "event_id", e.ID, "type", e.Type, "instrument", e.Instrument)
		return nil
	}
}

func typeLabel(t event.Type) string {
	switch t {
	case event.TypePriceTick, event.TypeTradeFill, event.TypePositionUpdate:
		return string(t)
	default:
		return "unknown"
	}
}

func prefix(body []byte) string {
	if len(body) > 180 {
		body = body[:180]
	}
	return string(body)
}
