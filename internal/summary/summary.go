// Package summary aggregates fictional archive objects into a daily lab report.
package summary

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/shopspring/decimal"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/event"
)

// PartNote is stored on each per-object summary.
const PartNote = "Aggregated from one fictional lab archive object. Duplicate event ids inside the object are counted once. Not a market report."

// DailyNote is stored on the combined daily file.
const DailyNote = "Rebuilt from per-object parts of fictional lab archives. Event ids that appear in more than one archive object are counted once. Concurrent Lambda runs can overwrite this combined file. The part files are the per-object record. Not a market report."

// Counts is the number of accepted lines of each event type.
type Counts struct {
	PriceTick      int `json:"price_tick"`
	TradeFill      int `json:"trade_fill"`
	PositionUpdate int `json:"position_update"`
}

// PartEvent is one archive line kept so a later merge can skip an event id
// that already appeared in another object.
type PartEvent struct {
	ID         string `json:"id"`
	Type       string `json:"type"`
	Instrument string `json:"instrument,omitempty"`
	AccountID  string `json:"account_id,omitempty"`
	Quantity   string `json:"quantity,omitempty"`
	Price      string `json:"price,omitempty"`
}

// Part is the summary of one archive object for one UTC day.
type Part struct {
	SourceKey              string      `json:"source_key"`
	Date                   string      `json:"date"`
	LineCount              int         `json:"line_count"`
	EventCounts            Counts      `json:"event_counts"`
	Instruments            []string    `json:"instruments"`
	Accounts               []string    `json:"accounts"`
	GrossTradeFillQuantity string      `json:"gross_trade_fill_quantity"`
	GrossTradeFillNotional string      `json:"gross_trade_fill_notional"`
	Events                 []PartEvent `json:"events"`
	Note                   string      `json:"note"`
}

// missingEvents reports a part that counts lines but does not list them, which
// is how parts were stored before the daily file deduplicated by event id.
func (p Part) missingEvents() bool {
	return p.LineCount > 0 && len(p.Events) == 0
}

// Daily is the combined summary for one UTC day.
type Daily struct {
	Date                   string    `json:"date"`
	GeneratedAt            time.Time `json:"generated_at"`
	SourceObjects          []string  `json:"source_objects"`
	LineCount              int       `json:"line_count"`
	EventCounts            Counts    `json:"event_counts"`
	Instruments            []string  `json:"instruments"`
	Accounts               []string  `json:"accounts"`
	GrossTradeFillQuantity string    `json:"gross_trade_fill_quantity"`
	GrossTradeFillNotional string    `json:"gross_trade_fill_notional"`
	Note                   string    `json:"note"`
}

// ParseLines reads newline-delimited archive lines.
func ParseLines(r io.Reader) ([]archive.Line, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	var lines []archive.Line
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		var line archive.Line
		if err := json.Unmarshal(raw, &line); err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		lines = append(lines, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return lines, nil
}

type agg struct {
	counts   Counts
	qty      decimal.Decimal
	notional decimal.Decimal
	inst     map[string]struct{}
	accts    map[string]struct{}
	seen     map[string]struct{}
	events   []PartEvent
	lines    int
}

func newAgg() *agg {
	return &agg{
		inst:  map[string]struct{}{},
		accts: map[string]struct{}{},
		seen:  map[string]struct{}{},
	}
}

func (a *agg) add(ev PartEvent, lineNo int) error {
	if ev.ID == "" {
		return fmt.Errorf("line %d: event id must be set", lineNo)
	}
	if _, ok := a.seen[ev.ID]; ok {
		return nil
	}
	a.seen[ev.ID] = struct{}{}
	a.events = append(a.events, ev)
	a.lines++
	switch event.Type(ev.Type) {
	case event.TypePriceTick:
		a.counts.PriceTick++
	case event.TypeTradeFill:
		a.counts.TradeFill++
		qty, err := decimal.NewFromString(ev.Quantity)
		if err != nil {
			return fmt.Errorf("line %d quantity: %w", lineNo, err)
		}
		price, err := decimal.NewFromString(ev.Price)
		if err != nil {
			return fmt.Errorf("line %d price: %w", lineNo, err)
		}
		a.qty = a.qty.Add(qty)
		a.notional = a.notional.Add(qty.Mul(price))
	case event.TypePositionUpdate:
		a.counts.PositionUpdate++
	default:
		return fmt.Errorf("line %d: unknown event type %q", lineNo, ev.Type)
	}
	if ev.Instrument != "" {
		a.inst[ev.Instrument] = struct{}{}
	}
	if ev.AccountID != "" {
		a.accts[ev.AccountID] = struct{}{}
	}
	return nil
}

func partEvent(line archive.Line) PartEvent {
	return PartEvent{
		ID:         line.Event.ID,
		Type:       string(line.Event.Type),
		Instrument: line.Event.Instrument,
		AccountID:  line.Event.AccountID,
		Quantity:   line.Event.Quantity,
		Price:      line.Event.Price,
	}
}

// PartsByDate groups lines by the UTC date of ProcessedAt.
// A repeated event id inside the same object is counted once.
func PartsByDate(sourceKey string, lines []archive.Line) ([]Part, error) {
	groups := map[string]*agg{}
	var order []string
	for i, line := range lines {
		if line.ProcessedAt.IsZero() {
			return nil, fmt.Errorf("line %d: processed_at must be set", i+1)
		}
		day := line.ProcessedAt.UTC().Format("2006-01-02")
		group, ok := groups[day]
		if !ok {
			group = newAgg()
			groups[day] = group
			order = append(order, day)
		}
		if err := group.add(partEvent(line), i+1); err != nil {
			return nil, err
		}
	}

	parts := make([]Part, 0, len(order))
	for _, day := range order {
		group := groups[day]
		parts = append(parts, Part{
			SourceKey:              sourceKey,
			Date:                   day,
			LineCount:              group.lines,
			EventCounts:            group.counts,
			Instruments:            mapKeys(group.inst),
			Accounts:               mapKeys(group.accts),
			GrossTradeFillQuantity: group.qty.String(),
			GrossTradeFillNotional: group.notional.Round(8).String(),
			Events:                 group.events,
			Note:                   PartNote,
		})
	}
	return parts, nil
}

// Merge combines per-object parts into one daily summary.
// The first part in source-key order keeps an event id; later copies are skipped
// so a retried archive object cannot inflate the daily counts.
func Merge(date string, parts []Part, generatedAt time.Time) (Daily, error) {
	daily := Daily{
		Date:          date,
		GeneratedAt:   generatedAt.UTC(),
		SourceObjects: []string{},
		Instruments:   []string{},
		Accounts:      []string{},
		Note:          DailyNote,
	}
	sources := map[string]struct{}{}
	combined := newAgg()
	ordered := append([]Part(nil), parts...)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].SourceKey < ordered[j].SourceKey
	})
	for _, part := range ordered {
		if part.Date != date {
			return Daily{}, fmt.Errorf("part %s has date %s, want %s", part.SourceKey, part.Date, date)
		}
		if _, ok := sources[part.SourceKey]; ok {
			continue
		}
		sources[part.SourceKey] = struct{}{}
		daily.SourceObjects = append(daily.SourceObjects, part.SourceKey)
		if part.missingEvents() {
			return Daily{}, fmt.Errorf("part %s is missing event ids", part.SourceKey)
		}
		for i, ev := range part.Events {
			if err := combined.add(ev, i+1); err != nil {
				return Daily{}, fmt.Errorf("part %s: %w", part.SourceKey, err)
			}
		}
	}
	sort.Strings(daily.SourceObjects)
	daily.LineCount = combined.lines
	daily.EventCounts = combined.counts
	daily.Instruments = mapKeys(combined.inst)
	daily.Accounts = mapKeys(combined.accts)
	daily.GrossTradeFillQuantity = combined.qty.String()
	daily.GrossTradeFillNotional = combined.notional.Round(8).String()
	return daily, nil
}

// PartKey is the object key for one source archive on one day.
func PartKey(date, sourceKey string) string {
	return "summaries/parts/" + date + "/" + sanitize(sourceKey) + ".json"
}

// DailyKey is the combined summary object key.
func DailyKey(date string) string {
	return "summaries/daily/" + date + ".json"
}

func sanitize(sourceKey string) string {
	out := make([]rune, 0, len(sourceKey))
	for _, r := range sourceKey {
		if r == '/' || r == ' ' {
			out = append(out, '_')
			continue
		}
		out = append(out, r)
	}
	return string(out)
}

func mapKeys(in map[string]struct{}) []string {
	out := make([]string, 0, len(in))
	for key := range in {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
