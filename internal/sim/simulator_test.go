package sim

import (
	"testing"
	"time"

	"github.com/narditech/market-events-go/internal/event"
)

func TestSimulatorIsDeterministicAsideFromIDs(t *testing.T) {
	fixed := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	a := New(42)
	b := New(42)
	a.now = func() time.Time { return fixed }
	b.now = func() time.Time { return fixed }

	seen := map[string]bool{}
	for i := 0; i < 40; i++ {
		left := a.Next()
		right := b.Next()
		if err := event.Validate(left); err != nil {
			t.Fatalf("event %d: %v", i, err)
		}
		if seen[left.ID] {
			t.Fatalf("duplicate id %s", left.ID)
		}
		seen[left.ID] = true
		left.ID = ""
		right.ID = ""
		if left != right {
			t.Fatalf("event %d differs:\n%+v\n%+v", i, left, right)
		}
	}
}

func TestSelectPublish(t *testing.T) {
	t.Parallel()

	prev := event.Event{ID: "prev-0001", Type: event.TypePriceTick}
	next := event.Event{ID: "next-0001", Type: event.TypeTradeFill}
	tests := []struct {
		name    string
		n       int
		every   int
		enabled bool
		wantID  string
	}{
		{name: "disabled", n: 5, every: 5, enabled: false, wantID: next.ID},
		{name: "not the interval", n: 4, every: 5, enabled: true, wantID: next.ID},
		{name: "repeat", n: 5, every: 5, enabled: true, wantID: prev.ID},
		{name: "no previous", n: 5, every: 5, enabled: true, wantID: next.ID},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			previous := prev
			if tt.name == "no previous" {
				previous.ID = ""
			}
			got := SelectPublish(tt.n, tt.every, tt.enabled, previous, next)
			if got.ID != tt.wantID {
				t.Fatalf("id = %s, want %s", got.ID, tt.wantID)
			}
		})
	}
}
