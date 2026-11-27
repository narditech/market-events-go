package event

import (
	"errors"
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		event Event
		field string
	}{
		{name: "price tick", event: tick(), field: ""},
		{name: "trade fill", event: fill(), field: ""},
		{name: "position transfer in", event: update(ReasonTransferIn, SideBuy), field: ""},
		{name: "position transfer out", event: update(ReasonTransferOut, SideSell), field: ""},
		{name: "position correction buy", event: update(ReasonCorrection, SideBuy), field: ""},
		{name: "position correction sell", event: update(ReasonCorrection, SideSell), field: ""},

		{name: "id too short", event: mutate(tick(), func(e *Event) { e.ID = "short" }), field: "id"},
		{name: "id has space", event: mutate(tick(), func(e *Event) { e.ID = "tick 00001" }), field: "id"},
		{name: "unknown type", event: mutate(tick(), func(e *Event) { e.Type = "quote" }), field: "type"},
		{name: "zero time", event: mutate(tick(), func(e *Event) { e.OccurredAt = time.Time{} }), field: "occurred_at"},
		{name: "far future", event: mutate(tick(), func(e *Event) { e.OccurredAt = time.Now().Add(10 * time.Minute) }), field: "occurred_at"},
		{name: "near future allowed", event: mutate(tick(), func(e *Event) { e.OccurredAt = time.Now().Add(2 * time.Minute) }), field: ""},
		{name: "lowercase instrument", event: mutate(tick(), func(e *Event) { e.Instrument = "nrd-alpha" }), field: "instrument"},
		{name: "instrument too short", event: mutate(tick(), func(e *Event) { e.Instrument = "A" }), field: "instrument"},

		{name: "tick missing price", event: mutate(tick(), func(e *Event) { e.Price = "" }), field: "price"},
		{name: "tick zero price", event: mutate(tick(), func(e *Event) { e.Price = "0" }), field: "price"},
		{name: "tick negative price", event: mutate(tick(), func(e *Event) { e.Price = "-1" }), field: "price"},
		{name: "tick too many decimals", event: mutate(tick(), func(e *Event) { e.Price = "1.123456789" }), field: "price"},
		{name: "tick scientific notation", event: mutate(tick(), func(e *Event) { e.Price = "1e2" }), field: "price"},
		{name: "tick leading zero", event: mutate(tick(), func(e *Event) { e.Price = "01.5" }), field: "price"},
		{name: "tick with account", event: mutate(tick(), func(e *Event) { e.AccountID = "BOOK-NORTH" }), field: "account_id"},
		{name: "tick with side", event: mutate(tick(), func(e *Event) { e.Side = SideBuy }), field: "side"},
		{name: "tick with quantity", event: mutate(tick(), func(e *Event) { e.Quantity = "1" }), field: "quantity"},
		{name: "tick with reason", event: mutate(tick(), func(e *Event) { e.Reason = ReasonCorrection }), field: "reason"},

		{name: "fill missing account", event: mutate(fill(), func(e *Event) { e.AccountID = "" }), field: "account_id"},
		{name: "fill account outside book namespace", event: mutate(fill(), func(e *Event) { e.AccountID = "CLIENT-ACME" }), field: "account_id"},
		{name: "fill bad side", event: mutate(fill(), func(e *Event) { e.Side = "hold" }), field: "side"},
		{name: "fill zero quantity", event: mutate(fill(), func(e *Event) { e.Quantity = "0" }), field: "quantity"},
		{name: "fill missing price", event: mutate(fill(), func(e *Event) { e.Price = "" }), field: "price"},
		{name: "fill with reason", event: mutate(fill(), func(e *Event) { e.Reason = ReasonCorrection }), field: "reason"},

		{name: "update missing reason", event: mutate(update(ReasonCorrection, SideBuy), func(e *Event) { e.Reason = "" }), field: "reason"},
		{name: "update unknown reason", event: mutate(update(ReasonCorrection, SideBuy), func(e *Event) { e.Reason = "exercise" }), field: "reason"},
		{name: "transfer in must buy", event: mutate(update(ReasonTransferIn, SideBuy), func(e *Event) { e.Side = SideSell }), field: "side"},
		{name: "transfer out must sell", event: mutate(update(ReasonTransferOut, SideSell), func(e *Event) { e.Side = SideBuy }), field: "side"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := Validate(tt.event)
			if tt.field == "" {
				if err != nil {
					t.Fatalf("Validate() error = %v", err)
				}
				return
			}
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("Validate() error = %v, want ValidationError", err)
			}
			if ve.Field != tt.field {
				t.Fatalf("field = %q, want %q (%s)", ve.Field, tt.field, ve.Message)
			}
		})
	}
}

func tick() Event {
	return Event{
		ID:         "tick-0001",
		Type:       TypePriceTick,
		OccurredAt: time.Date(2024, 6, 1, 15, 0, 0, 0, time.UTC),
		Instrument: "NRD-ALPHA",
		Price:      "101.25",
	}
}

func fill() Event {
	return Event{
		ID:         "fill-0001",
		Type:       TypeTradeFill,
		OccurredAt: time.Date(2024, 6, 1, 15, 0, 0, 0, time.UTC),
		Instrument: "NRD-ALPHA",
		AccountID:  "BOOK-NORTH",
		Side:       SideBuy,
		Quantity:   "10",
		Price:      "100",
	}
}

func update(reason string, side Side) Event {
	return Event{
		ID:         "adj-000001",
		Type:       TypePositionUpdate,
		OccurredAt: time.Date(2024, 6, 1, 15, 0, 0, 0, time.UTC),
		Instrument: "NRD-BETA",
		AccountID:  "BOOK-SOUTH",
		Side:       side,
		Quantity:   "2",
		Price:      "50.5",
		Reason:     reason,
	}
}

func mutate(e Event, fn func(*Event)) Event {
	fn(&e)
	return e
}
