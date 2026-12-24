package archive

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestFlushGroupsByDayAndHonorsBatchSize(t *testing.T) {
	t.Parallel()

	day1 := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	day2 := time.Date(2024, 6, 2, 10, 0, 0, 0, time.UTC)
	store := &memOutbox{pending: []Pending{
		{ID: 1, EventID: "e1", Payload: json.RawMessage(`{"n":1}`), CreatedAt: day1},
		{ID: 2, EventID: "e2", Payload: json.RawMessage(`{"n":2}`), CreatedAt: day1},
		{ID: 3, EventID: "e3", Payload: json.RawMessage(`{"n":3}`), CreatedAt: day2},
	}}
	upload := &memUpload{}
	f := &Flusher{Store: store, Upload: upload, BatchSize: 2, Log: discardLog()}

	if err := f.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(upload.objs) != 1 {
		t.Fatalf("objects = %d, want 1", len(upload.objs))
	}
	body, ok := upload.objs["archives/2024/06/01/outbox-1-2.jsonl"]
	if !ok {
		t.Fatalf("keys = %#v", upload.keys)
	}
	if string(body) != "{\"n\":1}\n{\"n\":2}\n" {
		t.Fatalf("body = %q", body)
	}
	if store.pending[0].ID != 3 {
		t.Fatalf("remaining = %+v", store.pending)
	}

	if err := f.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := upload.objs["archives/2024/06/02/outbox-3-3.jsonl"]; !ok {
		t.Fatalf("keys = %#v", upload.keys)
	}
	if len(store.pending) != 0 {
		t.Fatalf("pending left: %+v", store.pending)
	}
}

func TestFlushUploadErrorDoesNotMarkDelivered(t *testing.T) {
	t.Parallel()

	store := &memOutbox{pending: []Pending{
		{ID: 7, Payload: json.RawMessage(`{"n":7}`), CreatedAt: time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)},
	}}
	upload := &memUpload{err: errors.New("localstack down")}
	f := &Flusher{Store: store, Upload: upload, BatchSize: 10, Log: discardLog()}
	if err := f.Flush(context.Background()); err == nil {
		t.Fatal("expected upload error")
	}
	if len(store.marked) != 0 {
		t.Fatalf("marked = %#v", store.marked)
	}
	if len(store.pending) != 1 {
		t.Fatalf("pending = %+v", store.pending)
	}
}

func TestFlushMarkDeliveredErrorLeavesRowsPendingAndRetries(t *testing.T) {
	t.Parallel()

	store := &memOutbox{
		pending: []Pending{
			{ID: 11, EventID: "e11", Payload: json.RawMessage(`{"n":11}`), CreatedAt: time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)},
		},
		markErr: errors.New("postgres unavailable"),
	}
	upload := &memUpload{}
	f := &Flusher{Store: store, Upload: upload, BatchSize: 10, Log: discardLog()}

	if err := f.Flush(context.Background()); err == nil {
		t.Fatal("expected mark delivered error")
	}
	if len(upload.objs) != 1 {
		t.Fatalf("upload objects = %d, want 1", len(upload.objs))
	}
	if len(store.marked) != 0 {
		t.Fatalf("marked = %#v", store.marked)
	}
	if len(store.pending) != 1 || store.pending[0].ID != 11 {
		t.Fatalf("pending = %+v", store.pending)
	}

	store.markErr = nil
	if err := f.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(upload.keys) != 2 {
		t.Fatalf("retry uploads = %d, want 2 (%v)", len(upload.keys), upload.keys)
	}
	if upload.keys[0] != upload.keys[1] {
		t.Fatalf("retry key = %q, want %q", upload.keys[1], upload.keys[0])
	}
	if len(store.marked) != 1 || len(store.marked[0]) != 1 || store.marked[0][0] != 11 {
		t.Fatalf("marked = %#v", store.marked)
	}
	if len(store.pending) != 0 {
		t.Fatalf("pending left: %+v", store.pending)
	}
}

type memOutbox struct {
	pending []Pending
	marked  [][]int64
	keys    []string
	markErr error
}

func (m *memOutbox) Pending(_ context.Context, limit int) ([]Pending, error) {
	if limit > len(m.pending) {
		limit = len(m.pending)
	}
	out := make([]Pending, limit)
	copy(out, m.pending[:limit])
	return out, nil
}

func (m *memOutbox) Release(_ context.Context, _ []int64) error {
	return nil
}

func (m *memOutbox) MarkDelivered(_ context.Context, ids []int64, objectKey string) error {
	if m.markErr != nil {
		return m.markErr
	}
	m.marked = append(m.marked, append([]int64(nil), ids...))
	m.keys = append(m.keys, objectKey)
	drop := map[int64]bool{}
	for _, id := range ids {
		drop[id] = true
	}
	kept := m.pending[:0]
	for _, row := range m.pending {
		if !drop[row.ID] {
			kept = append(kept, row)
		}
	}
	m.pending = kept
	return nil
}

type memUpload struct {
	objs map[string][]byte
	keys []string
	err  error
}

func (m *memUpload) Upload(_ context.Context, key string, body []byte) error {
	if m.err != nil {
		return m.err
	}
	if m.objs == nil {
		m.objs = map[string][]byte{}
	}
	m.objs[key] = append([]byte(nil), body...)
	m.keys = append(m.keys, key)
	return nil
}

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
