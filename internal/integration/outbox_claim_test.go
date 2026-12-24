package integration

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/event"
	"github.com/narditech/market-events-go/internal/store"
)

func TestConcurrentFlushersClaimDisjointBatches(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)

	st := store.New(pool)
	recordFills(t, ctx, st, 12)

	upload := &memUpload{}
	delayed := delayUpload{inner: upload, delay: 40 * time.Millisecond}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			flusher := &archive.Flusher{
				Store:     store.New(pool),
				Upload:    delayed,
				BatchSize: 4,
				Log:       log,
			}
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				if err := flusher.Flush(ctx); err != nil {
					errCh <- err
					return
				}
				pending, err := st.CountPendingOutbox(ctx)
				if err != nil {
					errCh <- err
					return
				}
				if pending == 0 {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			errCh <- errFlushTimeout
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}

	assertCount(t, ctx, st.CountDeliveries, 12)
	assertCount(t, ctx, st.CountPendingOutbox, 0)

	seen := map[string]string{}
	upload.mu.Lock()
	defer upload.mu.Unlock()
	if len(upload.objs) == 0 {
		t.Fatal("expected archive objects")
	}
	for key, body := range upload.objs {
		for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
			var parsed archive.Line
			if err := json.Unmarshal([]byte(line), &parsed); err != nil {
				t.Fatal(err)
			}
			if prev, ok := seen[parsed.Event.ID]; ok {
				t.Fatalf("event %s uploaded in both %s and %s", parsed.Event.ID, prev, key)
			}
			seen[parsed.Event.ID] = key
		}
	}
	if len(seen) != 12 {
		t.Fatalf("unique archived events = %d, want 12", len(seen))
	}
}

func TestClaimLeaseBlocksOtherFlusherUntilExpiry(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)

	recorder := store.New(pool)
	recordFills(t, ctx, recorder, 3)

	lease := 700 * time.Millisecond
	holder := store.New(pool).WithLease(lease)
	claimed, err := holder.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 3 {
		t.Fatalf("claimed = %d, want 3", len(claimed))
	}

	other := store.New(pool).WithLease(lease)
	blocked, err := other.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocked) != 0 {
		t.Fatalf("other flusher claimed %d rows before lease expiry", len(blocked))
	}

	again, err := holder.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 3 {
		t.Fatalf("same claimer reclaim = %d, want 3", len(again))
	}

	deadline := time.Now().Add(3 * time.Second)
	var recovered []archive.Pending
	for time.Now().Before(deadline) {
		recovered, err = other.Pending(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(recovered) == 3 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(recovered) != 3 {
		t.Fatalf("recovered = %d, want 3 after lease expiry", len(recovered))
	}
}

func TestReleaseClaimLetsOtherFlusherProceed(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)

	recorder := store.New(pool)
	recordFills(t, ctx, recorder, 2)

	holder := store.New(pool)
	claimed, err := holder.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, len(claimed))
	for i, row := range claimed {
		ids[i] = row.ID
	}
	if err := holder.Release(ctx, ids); err != nil {
		t.Fatal(err)
	}

	other := store.New(pool)
	got, err := other.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("after release, other flusher got %d rows, want 2", len(got))
	}
}

func TestExpiredClaimIsFlushedByAnotherStore(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)

	recorder := store.New(pool)
	recordFills(t, ctx, recorder, 2)

	lease := 600 * time.Millisecond
	crashed := store.New(pool).WithLease(lease)
	claimed, err := crashed.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 2 {
		t.Fatalf("claimed = %d, want 2", len(claimed))
	}

	upload := &memUpload{}
	flusher := &archive.Flusher{
		Store:     store.New(pool),
		Upload:    upload,
		BatchSize: 10,
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := flusher.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		pending, err := recorder.CountPendingOutbox(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	assertCount(t, ctx, recorder.CountDeliveries, 2)
	assertCount(t, ctx, recorder.CountPendingOutbox, 0)
	if len(upload.objs) != 1 {
		t.Fatalf("objects = %d, want 1", len(upload.objs))
	}
}

var errFlushTimeout = timeoutError("flushers did not drain the outbox")

type timeoutError string

func (e timeoutError) Error() string { return string(e) }

type delayUpload struct {
	inner *memUpload
	delay time.Duration
}

func (d delayUpload) Upload(ctx context.Context, key string, body []byte) error {
	time.Sleep(d.delay)
	return d.inner.Upload(ctx, key, body)
}

func recordFills(t *testing.T, ctx context.Context, st *store.Store, n int) {
	t.Helper()
	at := time.Date(2024, 6, 1, 15, 0, 0, 0, time.UTC)
	for i := 1; i <= n; i++ {
		_, err := st.Record(ctx, event.Event{
			ID:         fillID(i),
			Type:       event.TypeTradeFill,
			OccurredAt: at,
			Instrument: "NRD-ALPHA",
			AccountID:  "BOOK-NORTH",
			Side:       event.SideBuy,
			Quantity:   "1",
			Price:      "10",
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func fillID(i int) string {
	return "fill-claim-" + strconv.Itoa(i)
}
