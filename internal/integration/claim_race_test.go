package integration

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/store"
)

// staleGateLock is the advisory lock that pauses the gated flusher.
const staleGateLock = 20240601

func TestStaleFlusherDoesNotTakeLiveClaim(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)
	recordFills(t, ctx, store.New(pool), 3)

	winner := store.New(pool)
	stale := pendingWithStaleSnapshot(t, ctx, pool, func() {
		claimed, err := winner.Pending(ctx, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(claimed) != 2 {
			t.Fatalf("winner claimed %d rows, want 2", len(claimed))
		}
	})

	if len(stale) != 1 || stale[0].EventID != fillID(3) {
		t.Fatalf("stale flusher got %v, want only %s", eventIDs(stale), fillID(3))
	}
	held, err := winner.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != 2 || held[0].EventID != fillID(1) || held[1].EventID != fillID(2) {
		t.Fatalf("winner still holds %v, want its first two rows", eventIDs(held))
	}
}

func TestStaleFlusherDoesNotClaimDeliveredRows(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)
	recordFills(t, ctx, store.New(pool), 3)

	winner := store.New(pool)
	stale := pendingWithStaleSnapshot(t, ctx, pool, func() {
		claimed, err := winner.Pending(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		ids := make([]int64, len(claimed))
		for i, row := range claimed {
			ids[i] = row.ID
		}
		if err := winner.MarkDelivered(ctx, ids, "archives/2024/06/01/outbox-1-3.jsonl"); err != nil {
			t.Fatal(err)
		}
	})

	if len(stale) != 0 {
		t.Fatalf("stale flusher got delivered rows %v", eventIDs(stale))
	}
	var claims int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM archive_claims`).Scan(&claims); err != nil {
		t.Fatal(err)
	}
	if claims != 0 {
		t.Fatalf("claims left on delivered rows = %d, want 0", claims)
	}
}

// pendingWithStaleSnapshot runs Pending on a second store and calls between
// after that query has taken its snapshot and before it locks any outbox row.
//
// The second store resolves archive_deliveries to a view in its own schema. The
// view waits on an advisory lock held by this helper, then reads the real table
// under the snapshot of the calling query. The store code itself is unchanged.
func pendingWithStaleSnapshot(t *testing.T, ctx context.Context, pool *pgxpool.Pool, between func()) []archive.Pending {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		DROP SCHEMA IF EXISTS stale_gate CASCADE;
		CREATE SCHEMA stale_gate;
		CREATE FUNCTION stale_gate.deliveries() RETURNS SETOF public.archive_deliveries
		LANGUAGE plpgsql STABLE AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock_shared(20240601);
			RETURN QUERY SELECT * FROM public.archive_deliveries;
		END $$;
		CREATE VIEW stale_gate.archive_deliveries AS SELECT * FROM stale_gate.deliveries();
	`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.WithoutCancel(ctx), `DROP SCHEMA IF EXISTS stale_gate CASCADE`); err != nil {
			t.Error(err)
		}
	})

	cfg, err := pgxpool.ParseConfig(pgDSN)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = "stale_gate,public"
	gated, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer gated.Close()

	gate, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gate.Rollback(ctx) }()
	if _, err := gate.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, staleGateLock); err != nil {
		t.Fatal(err)
	}

	type result struct {
		rows []archive.Pending
		err  error
	}
	done := make(chan result, 1)
	go func() {
		rows, err := store.New(gated).Pending(ctx, 10)
		done <- result{rows, err}
	}()

	deadline := time.Now().Add(10 * time.Second)
	for waiting := false; !waiting; {
		if time.Now().After(deadline) {
			t.Fatal("second flusher never reached the gate")
		}
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM pg_locks
				WHERE locktype = 'advisory' AND objid = $1 AND NOT granted
			)
		`, staleGateLock).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}

	between()
	if err := gate.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	return got.rows
}

func eventIDs(rows []archive.Pending) []string {
	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.EventID
	}
	return ids
}
