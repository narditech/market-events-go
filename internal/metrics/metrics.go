// Package metrics registers the Prometheus collectors for the lab processes.
package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	// EventsProduced counts fictional events accepted by the Kafka writer.
	EventsProduced = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "market_events_produced_total",
		Help: "Fictional events accepted by the Kafka writer in this process.",
	}, []string{"type"})

	// EventsConsumed counts handler outcomes for messages read from Kafka.
	EventsConsumed = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "market_events_consumed_total",
		Help: "Kafka messages handled by this process, by event type and result.",
	}, []string{"type", "result"})

	// ProcessingSeconds is the wall time spent in the consume handler.
	ProcessingSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "market_events_processing_seconds",
		Help:    "Wall time spent handling one consumed Kafka message.",
		Buckets: prometheus.DefBuckets,
	})

	// ArchiveBatches counts flush operations that uploaded a batch and recorded delivery.
	// A retry after a failed delivery mark increments this again.
	ArchiveBatches = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "market_events_archive_batches_total",
		Help: "Archive flushes that uploaded a batch and recorded delivery in this process.",
	})

	// ArchiveEvents counts events included in successful archive flushes.
	ArchiveEvents = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "market_events_archive_events_total",
		Help: "Events included in archive flushes that finished delivery in this process.",
	})

	// ArchiveErrors counts archive flush attempts that returned an error.
	ArchiveErrors = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "market_events_archive_errors_total",
		Help: "Archive flush attempts that returned an error in this process.",
	})
)

var registerOnce sync.Once

// Register adds the lab collectors to the default Prometheus registry once.
func Register() {
	registerOnce.Do(func() {
		prometheus.MustRegister(
			EventsProduced,
			EventsConsumed,
			ProcessingSeconds,
			ArchiveBatches,
			ArchiveEvents,
			ArchiveErrors,
		)
	})
}
