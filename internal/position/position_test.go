package position

import (
	"errors"
	"testing"

	"github.com/shopspring/decimal"
)

func TestApplySequences(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		steps   []step
		wantQty string
		wantAvg string
		wantPnL string
	}{
		{
			name:    "open long",
			steps:   []step{{Buy, "10", "100"}},
			wantQty: "10", wantAvg: "100", wantPnL: "0",
		},
		{
			name:    "add to long",
			steps:   []step{{Buy, "10", "100"}, {Buy, "10", "130"}},
			wantQty: "20", wantAvg: "115", wantPnL: "0",
		},
		{
			name:    "reduce long",
			steps:   []step{{Buy, "10", "100"}, {Buy, "10", "130"}, {Sell, "5", "140"}},
			wantQty: "15", wantAvg: "115", wantPnL: "125",
		},
		{
			name:    "close long",
			steps:   []step{{Buy, "10", "100"}, {Sell, "10", "90"}},
			wantQty: "0", wantAvg: "0", wantPnL: "-100",
		},
		{
			name:    "flip long to short",
			steps:   []step{{Buy, "10", "100"}, {Sell, "14", "110"}},
			wantQty: "-4", wantAvg: "110", wantPnL: "100",
		},
		{
			name:    "open short",
			steps:   []step{{Sell, "4", "90"}},
			wantQty: "-4", wantAvg: "90", wantPnL: "0",
		},
		{
			name:    "add to short",
			steps:   []step{{Sell, "2", "10"}, {Sell, "2", "20"}},
			wantQty: "-4", wantAvg: "15", wantPnL: "0",
		},
		{
			name:    "cover short partially",
			steps:   []step{{Sell, "4", "10"}, {Buy, "1", "8"}},
			wantQty: "-3", wantAvg: "10", wantPnL: "2",
		},
		{
			name:    "flip short to long",
			steps:   []step{{Sell, "2", "90"}, {Buy, "6", "100"}},
			wantQty: "4", wantAvg: "100", wantPnL: "-20",
		},
		{
			name: "worked example across flip",
			steps: []step{
				{Buy, "10", "100"},
				{Buy, "10", "130"},
				{Sell, "5", "140"},
				{Sell, "15", "110"},
				{Sell, "4", "90"},
				{Buy, "2", "80"},
				{Buy, "6", "100"},
			},
			wantQty: "4", wantAvg: "100", wantPnL: "50",
		},
		{
			name:    "repeating average rounds half away from zero",
			steps:   []step{{Buy, "1", "1"}, {Buy, "2", "2"}},
			wantQty: "3", wantAvg: "1.66666667", wantPnL: "0",
		},
		{
			name:    "later trade uses the rounded average",
			steps:   []step{{Buy, "1", "1"}, {Buy, "2", "2"}, {Buy, "3", "3"}},
			wantQty: "6", wantAvg: "2.33333334", wantPnL: "0",
		},
		{
			name:    "pnl uses the rounded average",
			steps:   []step{{Buy, "1", "1"}, {Buy, "2", "2"}, {Sell, "1", "2"}},
			wantQty: "2", wantAvg: "1.66666667", wantPnL: "0.33333333",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := Position{}
			for i, st := range tt.steps {
				next, err := got.Apply(st.side, dec(st.qty), dec(st.price))
				if err != nil {
					t.Fatalf("step %d: %v", i, err)
				}
				got = next
			}
			assertPosition(t, got, tt.wantQty, tt.wantAvg, tt.wantPnL)
		})
	}
}

func TestApplyRejectsBadInput(t *testing.T) {
	t.Parallel()

	start := Position{Quantity: dec("1"), AveragePrice: dec("10"), RealizedPnL: dec("3")}
	tests := []struct {
		name string
		side Side
		qty  string
		px   string
		want error
	}{
		{name: "zero quantity", side: Buy, qty: "0", px: "10", want: ErrQuantity},
		{name: "negative quantity", side: Buy, qty: "-1", px: "10", want: ErrQuantity},
		{name: "zero price", side: Buy, qty: "1", px: "0", want: ErrPrice},
		{name: "negative price", side: Sell, qty: "1", px: "-5", want: ErrPrice},
		{name: "unknown side", side: "hold", qty: "1", px: "10", want: ErrSide},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := start.Apply(tt.side, dec(tt.qty), dec(tt.px))
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			if !got.Quantity.IsZero() || !got.AveragePrice.IsZero() || !got.RealizedPnL.IsZero() {
				t.Fatalf("failed apply returned %+v", got)
			}
		})
	}
}

func TestApplyDoesNotMutateReceiver(t *testing.T) {
	t.Parallel()

	start := Position{Quantity: dec("10"), AveragePrice: dec("100"), RealizedPnL: dec("1")}
	if _, err := start.Apply(Buy, dec("1"), dec("110")); err != nil {
		t.Fatal(err)
	}
	assertPosition(t, start, "10", "100", "1")
}

type step struct {
	side  Side
	qty   string
	price string
}

func dec(raw string) decimal.Decimal {
	return decimal.RequireFromString(raw)
}

func assertPosition(t *testing.T, got Position, qty, avg, pnl string) {
	t.Helper()
	if !got.Quantity.Equal(dec(qty)) || !got.AveragePrice.Equal(dec(avg)) || !got.RealizedPnL.Equal(dec(pnl)) {
		t.Fatalf("position = qty %s avg %s pnl %s, want qty %s avg %s pnl %s",
			got.Quantity, got.AveragePrice, got.RealizedPnL, qty, avg, pnl)
	}
}
