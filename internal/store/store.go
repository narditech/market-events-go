// Package store writes the append-only audit trail and the running position projection.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/event"
	"github.com/narditech/market-events-go/internal/position"
)

const defaultClaimLease = 30 * time.Second

// Store persists accepted events in PostgreSQL.
type Store struct {
	pool      *pgxpool.Pool
	claimerID string
	lease     time.Duration
}

// Result is the outcome of recording one accepted event.
type Result struct {
	Duplicate bool
	Line      archive.Line
}

// New returns a store backed by pool. Each store claims outbox rows under its
// own id so two consumer processes do not share a lease.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, claimerID: uuid.NewString(), lease: defaultClaimLease}
}

// WithLease sets how long a claimed outbox row stays reserved if the flusher
// does not mark it delivered or release it. A non-positive duration is ignored.
func (s *Store) WithLease(lease time.Duration) *Store {
	if lease > 0 {
		s.lease = lease
	}
	return s
}

// Record validates nothing itself. The caller validates first.
// A repeated event id is reported as Duplicate and does not change positions.
func (s *Store) Record(ctx context.Context, e event.Event) (Result, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("begin tx: %w", err)
	}
	defer rollback(ctx, tx)

	payload, err := json.Marshal(e)
	if err != nil {
		return Result{}, fmt.Errorf("marshal event: %w", err)
	}

	var inserted string
	err = tx.QueryRow(ctx, `
		INSERT INTO audit_trail (event_id, event_type, instrument, account_id, payload, status)
		VALUES ($1, $2, $3, NULLIF($4, ''), $5::jsonb, 'accepted')
		ON CONFLICT (event_id) DO NOTHING
		RETURNING event_id
	`, e.ID, string(e.Type), e.Instrument, e.AccountID, payload).Scan(&inserted)
	if errors.Is(err, pgx.ErrNoRows) {
		return Result{Duplicate: true}, nil
	}
	if err != nil {
		return Result{}, fmt.Errorf("insert audit trail: %w", err)
	}

	var view *archive.PositionView
	switch e.Type {
	case event.TypePriceTick:
		if err := insertTick(ctx, tx, e); err != nil {
			return Result{}, err
		}
	case event.TypeTradeFill, event.TypePositionUpdate:
		view, err = applyPosition(ctx, tx, e)
		if err != nil {
			return Result{}, err
		}
	default:
		return Result{}, fmt.Errorf("unsupported event type %q", e.Type)
	}

	line := archive.Line{
		Event:       e,
		Position:    view,
		ProcessedAt: time.Now().UTC(),
	}
	linePayload, err := json.Marshal(line)
	if err != nil {
		return Result{}, fmt.Errorf("marshal archive line: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO archive_outbox (event_id, payload)
		VALUES ($1, $2::jsonb)
	`, e.ID, linePayload); err != nil {
		return Result{}, fmt.Errorf("insert archive outbox: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("commit event: %w", err)
	}
	return Result{Line: line}, nil
}

func insertTick(ctx context.Context, tx pgx.Tx, e event.Event) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO price_ticks (event_id, instrument, price, occurred_at)
		VALUES ($1, $2, $3, $4)
	`, e.ID, e.Instrument, e.Price, e.OccurredAt); err != nil {
		return fmt.Errorf("insert price tick: %w", err)
	}
	return nil
}

func applyPosition(ctx context.Context, tx pgx.Tx, e event.Event) (*archive.PositionView, error) {
	qty, err := decimal.NewFromString(e.Quantity)
	if err != nil {
		return nil, fmt.Errorf("parse quantity: %w", err)
	}
	price, err := decimal.NewFromString(e.Price)
	if err != nil {
		return nil, fmt.Errorf("parse price: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO positions (account_id, instrument, quantity, average_price, realized_pnl)
		VALUES ($1, $2, 0, 0, 0)
		ON CONFLICT (account_id, instrument) DO NOTHING
	`, e.AccountID, e.Instrument); err != nil {
		return nil, fmt.Errorf("ensure position row: %w", err)
	}

	var quantityText, averageText, pnlText string
	if err := tx.QueryRow(ctx, `
		SELECT quantity::text, average_price::text, realized_pnl::text
		FROM positions
		WHERE account_id = $1 AND instrument = $2
		FOR UPDATE
	`, e.AccountID, e.Instrument).Scan(&quantityText, &averageText, &pnlText); err != nil {
		return nil, fmt.Errorf("lock position: %w", err)
	}
	current, err := parsePosition(quantityText, averageText, pnlText)
	if err != nil {
		return nil, err
	}
	next, err := current.Apply(position.Side(e.Side), qty, price)
	if err != nil {
		return nil, fmt.Errorf("apply position: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE positions
		SET quantity = $3, average_price = $4, realized_pnl = $5, updated_at = now()
		WHERE account_id = $1 AND instrument = $2
	`, e.AccountID, e.Instrument, next.Quantity.String(), next.AveragePrice.String(), next.RealizedPnL.String()); err != nil {
		return nil, fmt.Errorf("update position: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO position_ledger (event_id, account_id, instrument, quantity, average_price, realized_pnl)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, e.ID, e.AccountID, e.Instrument, next.Quantity.String(), next.AveragePrice.String(), next.RealizedPnL.String()); err != nil {
		return nil, fmt.Errorf("insert position ledger: %w", err)
	}
	return &archive.PositionView{
		AccountID:    e.AccountID,
		Instrument:   e.Instrument,
		Quantity:     next.Quantity,
		AveragePrice: next.AveragePrice,
		RealizedPnL:  next.RealizedPnL,
	}, nil
}

// Pending claims undelivered outbox rows for this store, oldest first.
// The claim transaction commits before the caller uploads to S3, so a slow
// upload does not hold row locks. Another flusher skips rows whose lease is
// still live. The same claimer may take its own unexpired rows again, which
// lets a retry proceed after a failed upload or delivery mark. An expired
// lease can be taken by any flusher, including after a crash. The result can
// be shorter than limit, or empty, when another flusher won some of the rows.
func (s *Store) Pending(ctx context.Context, limit int) ([]archive.Pending, error) {
	if limit < 1 {
		return nil, fmt.Errorf("pending limit must be >= 1")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin claim tx: %w", err)
	}
	defer rollback(ctx, tx)

	rows, err := tx.Query(ctx, `
		SELECT o.id, o.event_id, o.payload, o.created_at
		FROM archive_outbox o
		WHERE NOT EXISTS (
			SELECT 1 FROM archive_deliveries d WHERE d.outbox_id = o.id
		)
		AND NOT EXISTS (
			SELECT 1 FROM archive_claims c
			WHERE c.outbox_id = o.id
			  AND c.claimed_until > clock_timestamp()
			  AND c.claimed_by <> $2
		)
		ORDER BY o.id
		LIMIT $1
		FOR UPDATE OF o SKIP LOCKED
	`, limit, s.claimerID)
	if err != nil {
		return nil, fmt.Errorf("list pending archive rows: %w", err)
	}

	var out []archive.Pending
	var ids []int64
	for rows.Next() {
		var row archive.Pending
		if err := rows.Scan(&row.ID, &row.EventID, &row.Payload, &row.CreatedAt); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan pending archive row: %w", err)
		}
		out = append(out, row)
		ids = append(ids, row.ID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate pending archive rows: %w", err)
	}
	rows.Close()

	if len(ids) > 0 {
		out, err = s.claim(ctx, tx, out, ids)
		if err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit archive claim: %w", err)
	}
	return out, nil
}

// claim reserves the locked rows and returns only the ones this store now holds.
// The locking query can read a snapshot taken just before another flusher
// committed its claim or delivery, so its filters are checked again here. This
// second statement sees those commits, and the row locks held by tx keep other
// flushers from claiming or delivering the same rows until tx ends.
func (s *Store) claim(ctx context.Context, tx pgx.Tx, locked []archive.Pending, ids []int64) ([]archive.Pending, error) {
	leaseMS := s.lease.Milliseconds()
	if leaseMS < 1 {
		leaseMS = 1
	}
	rows, err := tx.Query(ctx, `
		INSERT INTO archive_claims AS c (outbox_id, claimed_by, claimed_until)
		SELECT t.id, $2, clock_timestamp() + ($3 * interval '1 millisecond')
		FROM unnest($1::bigint[]) AS t(id)
		WHERE NOT EXISTS (
			SELECT 1 FROM archive_deliveries d WHERE d.outbox_id = t.id
		)
		ON CONFLICT (outbox_id) DO UPDATE
		SET claimed_by = EXCLUDED.claimed_by,
		    claimed_until = EXCLUDED.claimed_until
		WHERE c.claimed_by = EXCLUDED.claimed_by
		   OR c.claimed_until <= clock_timestamp()
		RETURNING c.outbox_id
	`, ids, s.claimerID, leaseMS)
	if err != nil {
		return nil, fmt.Errorf("claim archive rows: %w", err)
	}
	won, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("claim archive rows: %w", err)
	}
	held := make(map[int64]struct{}, len(won))
	for _, id := range won {
		held[id] = struct{}{}
	}
	kept := make([]archive.Pending, 0, len(won))
	for _, row := range locked {
		if _, ok := held[row.ID]; ok {
			kept = append(kept, row)
		}
	}
	return kept, nil
}

// Release drops this store's claims so another flusher can take the rows
// without waiting for the lease to expire.
func (s *Store) Release(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	if _, err := s.pool.Exec(ctx, `
		DELETE FROM archive_claims
		WHERE outbox_id = ANY($1::bigint[])
		  AND claimed_by = $2
	`, ids, s.claimerID); err != nil {
		return fmt.Errorf("release archive claims: %w", err)
	}
	return nil
}

// MarkDelivered records that the given outbox rows were uploaded to objectKey.
func (s *Store) MarkDelivered(ctx context.Context, ids []int64, objectKey string) error {
	if len(ids) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin delivery tx: %w", err)
	}
	defer rollback(ctx, tx)
	if _, err := tx.Exec(ctx, `
		INSERT INTO archive_deliveries (outbox_id, object_key)
		SELECT unnest($1::bigint[]), $2
		ON CONFLICT (outbox_id) DO NOTHING
	`, ids, objectKey); err != nil {
		return fmt.Errorf("insert archive deliveries: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM archive_claims
		WHERE outbox_id = ANY($1::bigint[])
	`, ids); err != nil {
		return fmt.Errorf("clear archive claims: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit archive deliveries: %w", err)
	}
	return nil
}

// Position returns the running projection. The boolean is false when no row exists.
func (s *Store) Position(ctx context.Context, accountID, instrument string) (position.Position, bool, error) {
	var quantityText, averageText, pnlText string
	err := s.pool.QueryRow(ctx, `
		SELECT quantity::text, average_price::text, realized_pnl::text
		FROM positions
		WHERE account_id = $1 AND instrument = $2
	`, accountID, instrument).Scan(&quantityText, &averageText, &pnlText)
	if errors.Is(err, pgx.ErrNoRows) {
		return position.Position{}, false, nil
	}
	if err != nil {
		return position.Position{}, false, fmt.Errorf("select position: %w", err)
	}
	pos, err := parsePosition(quantityText, averageText, pnlText)
	if err != nil {
		return position.Position{}, false, err
	}
	return pos, true, nil
}

// CountAudit returns accepted audit rows.
func (s *Store) CountAudit(ctx context.Context) (int, error) {
	return s.count(ctx, `SELECT count(*) FROM audit_trail`)
}

// CountLedger returns append-only position ledger rows.
func (s *Store) CountLedger(ctx context.Context) (int, error) {
	return s.count(ctx, `SELECT count(*) FROM position_ledger`)
}

// CountPriceTicks returns stored price ticks.
func (s *Store) CountPriceTicks(ctx context.Context) (int, error) {
	return s.count(ctx, `SELECT count(*) FROM price_ticks`)
}

// CountPendingOutbox returns outbox rows with no delivery record.
func (s *Store) CountPendingOutbox(ctx context.Context) (int, error) {
	return s.count(ctx, `
		SELECT count(*)
		FROM archive_outbox o
		LEFT JOIN archive_deliveries d ON d.outbox_id = o.id
		WHERE d.outbox_id IS NULL
	`)
}

// CountDeliveries returns recorded archive deliveries.
func (s *Store) CountDeliveries(ctx context.Context) (int, error) {
	return s.count(ctx, `SELECT count(*) FROM archive_deliveries`)
}

func (s *Store) count(ctx context.Context, query string) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, query).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func parsePosition(quantityText, averageText, pnlText string) (position.Position, error) {
	qty, err := decimal.NewFromString(quantityText)
	if err != nil {
		return position.Position{}, fmt.Errorf("parse quantity: %w", err)
	}
	avg, err := decimal.NewFromString(averageText)
	if err != nil {
		return position.Position{}, fmt.Errorf("parse average price: %w", err)
	}
	pnl, err := decimal.NewFromString(pnlText)
	if err != nil {
		return position.Position{}, fmt.Errorf("parse realized pnl: %w", err)
	}
	return position.Position{Quantity: qty, AveragePrice: avg, RealizedPnL: pnl}, nil
}

func rollback(ctx context.Context, tx pgx.Tx) {
	err := tx.Rollback(ctx)
	if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		slog.Error("rollback", "err", err)
	}
}
