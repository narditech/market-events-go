package summary

import (
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/event"
)

func TestPartsByDateAndMerge(t *testing.T) {
	t.Parallel()

	day := time.Date(2024, 6, 1, 15, 4, 5, 0, time.UTC)
	lines := []archive.Line{
		{
			Event: event.Event{
				ID: "tick-0001", Type: event.TypePriceTick, Instrument: "NRD-BETA", Price: "10",
			},
			ProcessedAt: day,
		},
		{
			Event: event.Event{
				ID: "fill-0001", Type: event.TypeTradeFill, Instrument: "NRD-ALPHA",
				AccountID: "BOOK-NORTH", Side: event.SideBuy, Quantity: "2", Price: "10.5",
			},
			ProcessedAt: day,
		},
		{
			Event: event.Event{
				ID: "fill-0002", Type: event.TypeTradeFill, Instrument: "NRD-ALPHA",
				AccountID: "BOOK-SOUTH", Side: event.SideSell, Quantity: "1", Price: "4",
			},
			ProcessedAt: day.Add(time.Minute),
		},
		{
			Event: event.Event{
				ID: "adj-000001", Type: event.TypePositionUpdate, Instrument: "NRD-GAMMA",
				AccountID: "BOOK-NORTH", Side: event.SideBuy, Quantity: "1", Price: "3", Reason: event.ReasonTransferIn,
			},
			ProcessedAt: day,
		},
	}

	parts, err := PartsByDate("archives/2024/06/01/outbox-1-4.jsonl", lines)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 1 {
		t.Fatalf("parts = %d", len(parts))
	}
	part := parts[0]
	if part.Date != "2024-06-01" || part.LineCount != 4 {
		t.Fatalf("part = %+v", part)
	}
	if part.EventCounts != (Counts{PriceTick: 1, TradeFill: 2, PositionUpdate: 1}) {
		t.Fatalf("counts = %+v", part.EventCounts)
	}
	if part.GrossTradeFillQuantity != "3" || part.GrossTradeFillNotional != "25" {
		t.Fatalf("fills = %s notional %s", part.GrossTradeFillQuantity, part.GrossTradeFillNotional)
	}
	if strings.Join(part.Instruments, ",") != "NRD-ALPHA,NRD-BETA,NRD-GAMMA" {
		t.Fatalf("instruments = %v", part.Instruments)
	}
	if strings.Join(part.Accounts, ",") != "BOOK-NORTH,BOOK-SOUTH" {
		t.Fatalf("accounts = %v", part.Accounts)
	}

	other := Part{
		SourceKey:              "archives/2024/06/01/outbox-5-5.jsonl",
		Date:                   "2024-06-01",
		LineCount:              1,
		EventCounts:            Counts{TradeFill: 1},
		Instruments:            []string{"NRD-BETA"},
		Accounts:               []string{"BOOK-NORTH"},
		GrossTradeFillQuantity: "4",
		GrossTradeFillNotional: "8",
		Events: []PartEvent{{
			ID: "fill-0005", Type: string(event.TypeTradeFill), Instrument: "NRD-BETA",
			AccountID: "BOOK-NORTH", Quantity: "4", Price: "2",
		}},
	}

	generated := time.Date(2024, 6, 2, 0, 0, 0, 0, time.UTC)
	daily, err := Merge("2024-06-01", []Part{other, part}, generated)
	if err != nil {
		t.Fatal(err)
	}
	if daily.LineCount != 5 || daily.EventCounts.TradeFill != 3 || daily.EventCounts.PriceTick != 1 {
		t.Fatalf("daily = %+v", daily)
	}
	if daily.GrossTradeFillQuantity != "7" || daily.GrossTradeFillNotional != "33" {
		t.Fatalf("daily fills = %s %s", daily.GrossTradeFillQuantity, daily.GrossTradeFillNotional)
	}
	if strings.Join(daily.SourceObjects, ",") != other.SourceKey+","+part.SourceKey &&
		strings.Join(daily.SourceObjects, ",") != part.SourceKey+","+other.SourceKey {
		t.Fatalf("sources = %v", daily.SourceObjects)
	}
	if !decimal.RequireFromString(daily.GrossTradeFillNotional).Equal(decimal.RequireFromString("33")) {
		t.Fatalf("notional %s", daily.GrossTradeFillNotional)
	}
}

func TestParseLinesAndReject(t *testing.T) {
	t.Parallel()

	raw := strings.Join([]string{
		`{"event":{"id":"tick-0001","type":"price_tick","occurred_at":"2024-06-01T15:04:05Z","instrument":"NRD-ALPHA","price":"10"},"processed_at":"2024-06-01T15:04:05Z"}`,
		"",
		`{"event":{"id":"fill-0001","type":"trade_fill","occurred_at":"2024-06-01T15:04:06Z","instrument":"NRD-ALPHA","account_id":"BOOK-NORTH","side":"buy","quantity":"1","price":"10"},"processed_at":"2024-06-01T15:04:06Z"}`,
	}, "\n")
	lines, err := ParseLines(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 2 || lines[1].Event.ID != "fill-0001" {
		t.Fatalf("lines = %+v", lines)
	}
	if _, err := ParseLines(strings.NewReader("{")); err == nil {
		t.Fatal("expected parse error")
	}
}

func TestPartsByDateRejectsUnknownType(t *testing.T) {
	t.Parallel()

	_, err := PartsByDate("archives/x.jsonl", []archive.Line{{
		Event:       event.Event{ID: "quote-0001", Type: "quote", Instrument: "NRD-ALPHA"},
		ProcessedAt: time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC),
	}})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestPartsByDateCountsDuplicateEventIDOnce(t *testing.T) {
	t.Parallel()

	day := time.Date(2024, 6, 1, 15, 0, 0, 0, time.UTC)
	line := archive.Line{
		Event: event.Event{
			ID: "fill-0001", Type: event.TypeTradeFill, Instrument: "NRD-ALPHA",
			AccountID: "BOOK-NORTH", Side: event.SideBuy, Quantity: "2", Price: "5",
		},
		ProcessedAt: day,
	}
	parts, err := PartsByDate("archives/2024/06/01/outbox-1-2.jsonl", []archive.Line{line, line})
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 1 || parts[0].LineCount != 1 || parts[0].EventCounts.TradeFill != 1 {
		t.Fatalf("part = %+v", parts)
	}
	if parts[0].GrossTradeFillQuantity != "2" || parts[0].GrossTradeFillNotional != "10" {
		t.Fatalf("fills = %s %s", parts[0].GrossTradeFillQuantity, parts[0].GrossTradeFillNotional)
	}
}

func TestMergeDeduplicatesEventIDsAcrossParts(t *testing.T) {
	t.Parallel()

	first := Part{
		SourceKey: "archives/2024/06/01/outbox-1-2.jsonl",
		Date:      "2024-06-01",
		LineCount: 2,
		Events: []PartEvent{
			{ID: "tick-0001", Type: string(event.TypePriceTick), Instrument: "NRD-ALPHA", Price: "10"},
			{ID: "fill-0001", Type: string(event.TypeTradeFill), Instrument: "NRD-ALPHA", AccountID: "BOOK-NORTH", Quantity: "2", Price: "5"},
		},
	}
	retry := Part{
		SourceKey: "archives/2024/06/01/outbox-1-3.jsonl",
		Date:      "2024-06-01",
		LineCount: 2,
		Events: []PartEvent{
			{ID: "fill-0001", Type: string(event.TypeTradeFill), Instrument: "NRD-ALPHA", AccountID: "BOOK-NORTH", Quantity: "2", Price: "5"},
			{ID: "fill-0002", Type: string(event.TypeTradeFill), Instrument: "NRD-BETA", AccountID: "BOOK-SOUTH", Quantity: "1", Price: "4"},
		},
	}
	daily, err := Merge("2024-06-01", []Part{retry, first}, time.Date(2024, 6, 2, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if daily.LineCount != 3 || daily.EventCounts != (Counts{PriceTick: 1, TradeFill: 2}) {
		t.Fatalf("daily = %+v", daily)
	}
	if daily.GrossTradeFillQuantity != "3" || daily.GrossTradeFillNotional != "14" {
		t.Fatalf("fills = %s notional %s", daily.GrossTradeFillQuantity, daily.GrossTradeFillNotional)
	}
	if strings.Join(daily.SourceObjects, ",") != first.SourceKey+","+retry.SourceKey {
		t.Fatalf("sources = %v", daily.SourceObjects)
	}
}

func TestMergeRejectsPartWithoutEventIDs(t *testing.T) {
	t.Parallel()

	_, err := Merge("2024-06-01", []Part{{
		SourceKey: "archives/x.jsonl",
		Date:      "2024-06-01",
		LineCount: 1,
	}}, time.Now())
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMergeRejectsMismatchedDate(t *testing.T) {
	t.Parallel()

	_, err := Merge("2024-06-01", []Part{{
		SourceKey:              "archives/x.jsonl",
		Date:                   "2024-06-02",
		GrossTradeFillQuantity: "0",
		GrossTradeFillNotional: "0",
	}}, time.Now())
	if err == nil {
		t.Fatal("expected error")
	}
}
