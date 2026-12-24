package summary

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
)

func TestHandleWritesPartAndDailySummary(t *testing.T) {
	t.Parallel()

	store := newMemStore()
	key := "archives/2024/06/01/outbox-1-2.jsonl"
	store.objs[key] = []byte(strings.Join([]string{
		`{"event":{"id":"tick-0001","type":"price_tick","occurred_at":"2024-06-01T15:00:00Z","instrument":"NRD-ALPHA","price":"10"},"processed_at":"2024-06-01T15:00:00Z"}`,
		`{"event":{"id":"fill-0001","type":"trade_fill","occurred_at":"2024-06-01T15:00:01Z","instrument":"NRD-ALPHA","account_id":"BOOK-NORTH","side":"buy","quantity":"2","price":"5"},"processed_at":"2024-06-01T15:00:01Z"}`,
	}, "\n") + "\n")

	h := &Handler{Store: store, Now: func() time.Time {
		return time.Date(2024, 6, 1, 16, 0, 0, 0, time.UTC)
	}}
	err := h.Handle(context.Background(), events.S3Event{Records: []events.S3EventRecord{
		s3record("nardi-tech-lab-archive", key),
		s3record("nardi-tech-lab-archive", "summaries/daily/2024-06-01.json"),
	}})
	if err != nil {
		t.Fatal(err)
	}

	partKey := PartKey("2024-06-01", key)
	var part Part
	if err := json.Unmarshal(store.objs[partKey], &part); err != nil {
		t.Fatal(err)
	}
	if part.EventCounts.PriceTick != 1 || part.EventCounts.TradeFill != 1 || part.GrossTradeFillQuantity != "2" {
		t.Fatalf("part = %+v", part)
	}
	var daily Daily
	if err := json.Unmarshal(store.objs[DailyKey("2024-06-01")], &daily); err != nil {
		t.Fatal(err)
	}
	if daily.LineCount != 2 || daily.GrossTradeFillNotional != "10" {
		t.Fatalf("daily = %+v", daily)
	}

	second := "archives/2024/06/01/outbox-3-3.jsonl"
	store.objs[second] = []byte(`{"event":{"id":"fill-0002","type":"trade_fill","occurred_at":"2024-06-01T15:02:00Z","instrument":"NRD-BETA","account_id":"BOOK-SOUTH","side":"sell","quantity":"1","price":"4"},"processed_at":"2024-06-01T15:02:00Z"}` + "\n")
	if err := h.Handle(context.Background(), events.S3Event{Records: []events.S3EventRecord{
		s3record("nardi-tech-lab-archive", second),
	}}); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(store.objs[DailyKey("2024-06-01")], &daily); err != nil {
		t.Fatal(err)
	}
	if daily.LineCount != 3 || daily.EventCounts.TradeFill != 2 || daily.GrossTradeFillQuantity != "3" {
		t.Fatalf("merged daily = %+v", daily)
	}
}

func TestHandleDeduplicatesOverlappingArchiveObjects(t *testing.T) {
	t.Parallel()

	store := newMemStore()
	first := "archives/2024/06/01/outbox-1-2.jsonl"
	retry := "archives/2024/06/01/outbox-1-3.jsonl"
	store.objs[first] = []byte(strings.Join([]string{
		`{"event":{"id":"tick-0001","type":"price_tick","occurred_at":"2024-06-01T15:00:00Z","instrument":"NRD-ALPHA","price":"10"},"processed_at":"2024-06-01T15:00:00Z"}`,
		`{"event":{"id":"fill-0001","type":"trade_fill","occurred_at":"2024-06-01T15:00:01Z","instrument":"NRD-ALPHA","account_id":"BOOK-NORTH","side":"buy","quantity":"2","price":"5"},"processed_at":"2024-06-01T15:00:01Z"}`,
	}, "\n") + "\n")
	store.objs[retry] = []byte(strings.Join([]string{
		`{"event":{"id":"fill-0001","type":"trade_fill","occurred_at":"2024-06-01T15:00:01Z","instrument":"NRD-ALPHA","account_id":"BOOK-NORTH","side":"buy","quantity":"2","price":"5"},"processed_at":"2024-06-01T15:00:01Z"}`,
		`{"event":{"id":"fill-0002","type":"trade_fill","occurred_at":"2024-06-01T15:02:00Z","instrument":"NRD-BETA","account_id":"BOOK-SOUTH","side":"sell","quantity":"1","price":"4"},"processed_at":"2024-06-01T15:02:00Z"}`,
	}, "\n") + "\n")

	h := &Handler{Store: store, Now: func() time.Time {
		return time.Date(2024, 6, 1, 16, 0, 0, 0, time.UTC)
	}}
	if err := h.Handle(context.Background(), events.S3Event{Records: []events.S3EventRecord{
		s3record("nardi-tech-lab-archive", first),
	}}); err != nil {
		t.Fatal(err)
	}
	if err := h.Handle(context.Background(), events.S3Event{Records: []events.S3EventRecord{
		s3record("nardi-tech-lab-archive", retry),
	}}); err != nil {
		t.Fatal(err)
	}

	var daily Daily
	if err := json.Unmarshal(store.objs[DailyKey("2024-06-01")], &daily); err != nil {
		t.Fatal(err)
	}
	if daily.LineCount != 3 || daily.EventCounts.PriceTick != 1 || daily.EventCounts.TradeFill != 2 {
		t.Fatalf("daily = %+v", daily)
	}
	if daily.GrossTradeFillQuantity != "3" || daily.GrossTradeFillNotional != "14" {
		t.Fatalf("fills = %s notional %s", daily.GrossTradeFillQuantity, daily.GrossTradeFillNotional)
	}
	if len(daily.SourceObjects) != 2 {
		t.Fatalf("sources = %v", daily.SourceObjects)
	}
}

func TestHandleRefreshesPartStoredWithoutEvents(t *testing.T) {
	t.Parallel()

	store := newMemStore()
	oldKey := "archives/2024/06/01/outbox-1-1.jsonl"
	newKey := "archives/2024/06/01/outbox-1-2.jsonl"
	first := `{"event":{"id":"fill-0001","type":"trade_fill","occurred_at":"2024-06-01T15:00:01Z","instrument":"NRD-ALPHA","account_id":"BOOK-NORTH","side":"buy","quantity":"2","price":"5"},"processed_at":"2024-06-01T15:00:01Z"}`
	second := `{"event":{"id":"fill-0002","type":"trade_fill","occurred_at":"2024-06-01T15:02:00Z","instrument":"NRD-BETA","account_id":"BOOK-SOUTH","side":"sell","quantity":"1","price":"4"},"processed_at":"2024-06-01T15:02:00Z"}`
	store.objs[oldKey] = []byte(first + "\n")
	store.objs[newKey] = []byte(first + "\n" + second + "\n")
	oldPart := PartKey("2024-06-01", oldKey)
	store.objs[oldPart] = []byte(`{"source_key":"` + oldKey + `","date":"2024-06-01","line_count":1,"event_counts":{"trade_fill":1},"gross_trade_fill_quantity":"2","gross_trade_fill_notional":"10"}`)

	h := &Handler{Store: store}
	evt := events.S3Event{Records: []events.S3EventRecord{s3record("bucket", newKey)}}
	if err := h.Handle(context.Background(), evt); err != nil {
		t.Fatal(err)
	}

	var daily Daily
	if err := json.Unmarshal(store.objs[DailyKey("2024-06-01")], &daily); err != nil {
		t.Fatal(err)
	}
	if daily.LineCount != 2 || daily.GrossTradeFillQuantity != "3" || daily.GrossTradeFillNotional != "14" {
		t.Fatalf("daily = %+v", daily)
	}
	var part Part
	if err := json.Unmarshal(store.objs[oldPart], &part); err != nil {
		t.Fatal(err)
	}
	if len(part.Events) != 1 || part.Events[0].ID != "fill-0001" {
		t.Fatalf("refreshed part events = %+v", part.Events)
	}

	store.objs[oldPart] = []byte(`{"source_key":"archives/gone.jsonl","date":"2024-06-01","line_count":1}`)
	if err := h.Handle(context.Background(), evt); err == nil {
		t.Fatal("expected error when the archive object is gone")
	}
}

func TestHandleRejectsMalformedArchive(t *testing.T) {
	t.Parallel()

	store := newMemStore()
	store.objs["archives/bad.jsonl"] = []byte("{")
	h := &Handler{Store: store}
	err := h.Handle(context.Background(), events.S3Event{Records: []events.S3EventRecord{
		s3record("bucket", "archives/bad.jsonl"),
	}})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestHandleEmptyArchiveWritesNothing(t *testing.T) {
	t.Parallel()

	store := newMemStore()
	store.objs["archives/empty.jsonl"] = []byte("\n")
	h := &Handler{Store: store}
	if err := h.Handle(context.Background(), events.S3Event{Records: []events.S3EventRecord{
		s3record("bucket", "archives/empty.jsonl"),
	}}); err != nil {
		t.Fatal(err)
	}
	if len(store.objs) != 1 {
		t.Fatalf("objects = %#v", store.objs)
	}
}

func s3record(bucket, key string) events.S3EventRecord {
	return events.S3EventRecord{
		S3: events.S3Entity{
			Bucket: events.S3Bucket{Name: bucket},
			Object: events.S3Object{Key: key},
		},
	}
}

type memStore struct {
	objs map[string][]byte
}

func newMemStore() *memStore {
	return &memStore{objs: map[string][]byte{}}
}

func (m *memStore) Get(_ context.Context, _, key string) ([]byte, error) {
	body, ok := m.objs[key]
	if !ok {
		return nil, errMissing(key)
	}
	return append([]byte(nil), body...), nil
}

func (m *memStore) Put(_ context.Context, _, key, _ string, body []byte) error {
	m.objs[key] = append([]byte(nil), body...)
	return nil
}

func (m *memStore) List(_ context.Context, _, prefix string) ([]string, error) {
	var keys []string
	for key := range m.objs {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

type errMissing string

func (e errMissing) Error() string { return "missing " + string(e) }
