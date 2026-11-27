// Package sim builds fictional market events for the lab producer.
package sim

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/narditech/market-events-go/internal/event"
)

// Simulator emits price ticks, trade fills, and position updates for internal books.
type Simulator struct {
	rng         *rand.Rand
	seed        uint64
	instruments []string
	accounts    []string
	now         func() time.Time
	seq         int
}

// New returns a simulator. A seed of zero uses the current time so each process differs.
func New(seed int64) *Simulator {
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	u := uint64(seed) //#nosec G115 -- seed bits are an explicit simulator input
	return &Simulator{
		//#nosec G404 -- fictional event simulator; ids come from uuid, not this RNG
		rng:         rand.New(rand.NewPCG(u, u^0x9e3779b97f4a7c15)),
		seed:        u,
		instruments: []string{"NRD-ALPHA", "NRD-BETA", "NRD-GAMMA"},
		accounts:    []string{"BOOK-NORTH", "BOOK-SOUTH"},
		now:         time.Now,
	}
}

// Seed returns the seed used to build the random source.
func (s *Simulator) Seed() int64 {
	return int64(s.seed) //#nosec G115 -- seed is logged so a lab run can be repeated
}

// Next returns the next fictional event. Identifiers are random UUIDs.
func (s *Simulator) Next() event.Event {
	s.seq++
	now := s.now().UTC()
	switch s.seq % 5 {
	case 1, 2:
		return s.tick(now)
	case 3, 4:
		return s.fill(now)
	default:
		return s.adjustment(now)
	}
}

// SelectPublish repeats prev on every n-th publication when enabled.
// Otherwise it returns next.
func SelectPublish(n, every int, enabled bool, prev, next event.Event) event.Event {
	if enabled && every > 0 && n > 0 && n%every == 0 && prev.ID != "" {
		return prev
	}
	return next
}

func (s *Simulator) tick(now time.Time) event.Event {
	return event.Event{
		ID:         uuid.NewString(),
		Type:       event.TypePriceTick,
		OccurredAt: now,
		Instrument: s.pick(s.instruments),
		Price:      s.price(),
	}
}

func (s *Simulator) fill(now time.Time) event.Event {
	side := event.SideBuy
	if s.rng.IntN(2) == 1 {
		side = event.SideSell
	}
	return event.Event{
		ID:         uuid.NewString(),
		Type:       event.TypeTradeFill,
		OccurredAt: now,
		Instrument: s.pick(s.instruments),
		AccountID:  s.pick(s.accounts),
		Side:       side,
		Quantity:   s.quantity(),
		Price:      s.price(),
	}
}

func (s *Simulator) adjustment(now time.Time) event.Event {
	choices := []struct {
		reason string
		side   event.Side
	}{
		{event.ReasonTransferIn, event.SideBuy},
		{event.ReasonTransferOut, event.SideSell},
		{event.ReasonCorrection, event.SideBuy},
		{event.ReasonCorrection, event.SideSell},
	}
	choice := choices[s.rng.IntN(len(choices))]
	return event.Event{
		ID:         uuid.NewString(),
		Type:       event.TypePositionUpdate,
		OccurredAt: now,
		Instrument: s.pick(s.instruments),
		AccountID:  s.pick(s.accounts),
		Side:       choice.side,
		Quantity:   s.quantity(),
		Price:      s.price(),
		Reason:     choice.reason,
	}
}

func (s *Simulator) pick(values []string) string {
	return values[s.rng.IntN(len(values))]
}

func (s *Simulator) price() string {
	whole := 50 + s.rng.IntN(100)
	frac := s.rng.IntN(100)
	return fmt.Sprintf("%d.%02d", whole, frac)
}

func (s *Simulator) quantity() string {
	return strconv.Itoa(1 + s.rng.IntN(10))
}
