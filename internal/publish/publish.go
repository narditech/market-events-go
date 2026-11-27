// Package publish writes one fictional event to Kafka.
package publish

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/segmentio/kafka-go"

	"github.com/narditech/market-events-go/internal/event"
)

// Publish sends event to the writer's topic. The instrument is the record key.
func Publish(ctx context.Context, writer *kafka.Writer, e event.Event) error {
	body, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	if err := writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(e.Instrument),
		Value: body,
		Time:  e.OccurredAt,
	}); err != nil {
		return fmt.Errorf("write event %s: %w", e.ID, err)
	}
	return nil
}
