package consume

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/segmentio/kafka-go"

	"github.com/narditech/market-events-go/internal/event"
	"github.com/narditech/market-events-go/internal/store"
)

func TestHandler(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	valid := []byte(`{"id":"fill-0001","type":"trade_fill","occurred_at":"2024-06-01T15:00:00Z","instrument":"NRD-ALPHA","account_id":"BOOK-NORTH","side":"buy","quantity":"1","price":"10"}`)

	tests := []struct {
		name      string
		payload   []byte
		recordErr error
		duplicate bool
		wantCalls int
		wantErr   bool
	}{
		{name: "invalid json", payload: []byte("{"), wantCalls: 0},
		{name: "invalid event", payload: []byte(`{"id":"x","type":"price_tick"}`), wantCalls: 0},
		{name: "accepted", payload: valid, wantCalls: 1},
		{name: "duplicate", payload: valid, duplicate: true, wantCalls: 1},
		{name: "store error", payload: valid, recordErr: errors.New("db down"), wantCalls: 1, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &fakeRecorder{err: tt.recordErr, duplicate: tt.duplicate}
			handle := NewHandler(rec, log)
			err := handle(context.Background(), kafka.Message{Value: tt.payload, Partition: 0, Offset: 3})
			if tt.wantErr && err == nil {
				t.Fatal("expected error")
			}
			if !tt.wantErr && err != nil {
				t.Fatal(err)
			}
			if rec.calls != tt.wantCalls {
				t.Fatalf("calls = %d, want %d", rec.calls, tt.wantCalls)
			}
		})
	}
}

type fakeRecorder struct {
	calls     int
	err       error
	duplicate bool
}

func (f *fakeRecorder) Record(_ context.Context, e event.Event) (store.Result, error) {
	f.calls++
	if f.err != nil {
		return store.Result{}, f.err
	}
	if e.ID == "" {
		return store.Result{}, errors.New("missing id")
	}
	return store.Result{Duplicate: f.duplicate}, nil
}
