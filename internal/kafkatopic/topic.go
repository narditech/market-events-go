// Package kafkatopic creates the lab topic before the first produce or consume.
package kafkatopic

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

// Ensure creates topic with one partition when it is missing.
// Kafka can report the topic as missing for a short time after creation, so this retries.
func Ensure(ctx context.Context, brokers []string, topic string) error {
	client := &kafka.Client{Addr: kafka.TCP(brokers...), Timeout: 10 * time.Second}
	var last error
	for attempt := 0; attempt < 10; attempt++ {
		resp, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
			Topics: []kafka.TopicConfig{{
				Topic:             topic,
				NumPartitions:     1,
				ReplicationFactor: 1,
			}},
		})
		if err != nil {
			last = err
		} else if topicErr := resp.Errors[topic]; topicErr != nil && !AlreadyExists(topicErr) {
			last = topicErr
		} else {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return fmt.Errorf("create topic %s: %w", topic, last)
}

// AlreadyExists reports whether err means the topic is already present.
func AlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, kafka.TopicAlreadyExists) {
		return true
	}
	return strings.Contains(err.Error(), "Topic Already Exists")
}

// Unknown reports whether err is Kafka's unknown-topic response.
// Auto-creation can return this once before the topic is visible.
func Unknown(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, kafka.UnknownTopicOrPartition) {
		return true
	}
	return strings.Contains(err.Error(), "Unknown Topic Or Partition")
}
