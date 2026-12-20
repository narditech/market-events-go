package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/consume"
	"github.com/narditech/market-events-go/internal/event"
	"github.com/narditech/market-events-go/internal/kafkatopic"
	"github.com/narditech/market-events-go/internal/store"
)

// TestConsumerCrashBeforeOffsetCommit records one event, fails the Kafka
// offset commit, then restarts a consumer in the same group. Redelivery must
// leave the audit trail, ledger, position, and archive with a single record.
func TestConsumerCrashBeforeOffsetCommit(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)
	st := store.New(pool)

	topic := "market.events.redelivery"
	group := "it-redelivery"
	if err := kafkatopic.Ensure(ctx, brokers, topic); err != nil {
		t.Fatal(err)
	}

	fill := event.Event{
		ID:         "fill-crash-1",
		Type:       event.TypeTradeFill,
		OccurredAt: time.Date(2024, 6, 1, 15, 0, 0, 0, time.UTC),
		Instrument: "NRD-ALPHA",
		AccountID:  "BOOK-NORTH",
		Side:       event.SideBuy,
		Quantity:   "10",
		Price:      "100",
	}
	body, err := json.Marshal(fill)
	if err != nil {
		t.Fatal(err)
	}
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		BatchSize:              1,
		BatchTimeout:           10 * time.Millisecond,
	}
	if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(fill.Instrument), Value: body}); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	crashErr := errors.New("simulated crash before kafka offset commit")
	crashReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		MinBytes:       1,
		MaxBytes:       1e6,
		MaxWait:        200 * time.Millisecond,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0,
	})
	crashCtx, crashCancel := context.WithCancel(ctx)
	crashDone := make(chan error, 1)
	go func() {
		crashDone <- (&consume.Loop{
			Reader: crashBeforeCommit{inner: crashReader, err: crashErr},
			Handle: consume.NewHandler(st, log),
			Log:    log,
		}).Run(crashCtx)
	}()

	select {
	case err := <-crashDone:
		if err == nil || !errors.Is(err, crashErr) {
			crashCancel()
			_ = crashReader.Close()
			t.Fatalf("crash consumer error = %v, want commit failure wrapping %v", err, crashErr)
		}
	case <-time.After(90 * time.Second):
		crashCancel()
		_ = crashReader.Close()
		t.Fatal("crash consumer did not stop after the failed offset commit")
	}
	crashCancel()
	if err := crashReader.Close(); err != nil {
		t.Fatal(err)
	}

	assertCount(t, ctx, st.CountAudit, 1)
	assertCount(t, ctx, st.CountLedger, 1)
	assertCount(t, ctx, st.CountPendingOutbox, 1)
	assertPosition(t, ctx, st, "BOOK-NORTH", "NRD-ALPHA", "10", "100", "0")

	restartReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        group,
		MinBytes:       1,
		MaxBytes:       1e6,
		MaxWait:        200 * time.Millisecond,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0,
	})
	var handled atomic.Int32
	inner := consume.NewHandler(st, log)
	runCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		errCh <- (&consume.Loop{
			Reader: restartReader,
			Handle: func(ctx context.Context, msg kafka.Message) error {
				err := inner(ctx, msg)
				if err == nil {
					handled.Add(1)
				}
				return err
			},
			Log: log,
		}).Run(runCtx)
	}()

	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if handled.Load() >= 1 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("restarted consumer did not stop")
	}
	if err := restartReader.Close(); err != nil {
		t.Fatal(err)
	}
	if handled.Load() < 1 {
		t.Fatal("restarted consumer did not redeliver the uncommitted event")
	}

	assertCount(t, ctx, st.CountAudit, 1)
	assertCount(t, ctx, st.CountLedger, 1)
	assertCount(t, ctx, st.CountPendingOutbox, 1)
	assertCount(t, ctx, st.CountDeliveries, 0)
	assertPosition(t, ctx, st, "BOOK-NORTH", "NRD-ALPHA", "10", "100", "0")

	upload := &memUpload{}
	flusher := &archive.Flusher{Store: st, Upload: upload, BatchSize: 20, Log: log}
	if err := flusher.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(upload.objs) != 1 {
		t.Fatalf("archive objects = %d, want 1 (%v)", len(upload.objs), upload.keys)
	}
	var archiveBody []byte
	for _, value := range upload.objs {
		archiveBody = value
	}
	lines := strings.Split(strings.TrimSpace(string(archiveBody)), "\n")
	if len(lines) != 1 {
		t.Fatalf("jsonl lines = %d, want 1", len(lines))
	}
	if strings.Count(string(archiveBody), "fill-crash-1") != 1 {
		t.Fatalf("archive body = %s", archiveBody)
	}
	assertCount(t, ctx, st.CountDeliveries, 1)
	assertCount(t, ctx, st.CountPendingOutbox, 0)
}

// crashBeforeCommit lets FetchMessage succeed and fails CommitMessages so the
// test can stop in the window after Store.Record and before the offset commit.
type crashBeforeCommit struct {
	inner consume.Reader
	err   error
}

func (c crashBeforeCommit) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return c.inner.FetchMessage(ctx)
}

func (c crashBeforeCommit) CommitMessages(context.Context, ...kafka.Message) error {
	return c.err
}
