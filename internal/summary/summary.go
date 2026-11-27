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
const PartNote = "Aggregated from one fictional lab archive object. Not a market report."

// DailyNote is stored on the combined daily file.
const DailyNote = "Rebuilt from per-object parts of fictional lab archives. Concurrent Lambda runs can overwrite this combined file. The part files are the per-object record. Not a market report."

// Counts is the number of accepted lines of each event type.
type Counts struct {
	PriceTick      int `json:"price_tick"`
	TradeFill      int `json:"trade_fill"`
	PositionUpdate int `json:"position_update"`
}

// Part is the summary of one archive object for one UTC day.
type Part struct {
	SourceKey              string   `json:"source_key"`
	Date                   string   `json:"date"`
	LineCount              int      `json:"line_count"`
	EventCounts            Counts   `json:"event_counts"`
	Instruments            []string `json:"instruments"`
	Accounts               []string `json:"accounts"`
	GrossTradeFillQuantity string   `json:"gross_trade_fill_quantity"`
	GrossTradeFillNotional string   `json:"gross_trade_fill_notional"`
	Note                   string   `json:"note"`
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

// PartsByDate groups lines by the UTC date of ProcessedAt.
func PartsByDate(sourceKey string, lines []archive.Line) ([]Part, error) {
	type acc struct {
		part     Part
		qty      decimal.Decimal
		notional decimal.Decimal
		inst     map[string]struct{}
		accts    map[string]struct{}
	}
	groups := map[string]*acc{}
	var order []string
	for i, line := range lines {
		if line.ProcessedAt.IsZero() {
			return nil, fmt.Errorf("line %d: processed_at must be set", i+1)
		}
		day := line.ProcessedAt.UTC().Format("2006-01-02")
		group, ok := groups[day]
		if !ok {
			group = &acc{
				part: Part{
					SourceKey:   sourceKey,
					Date:        day,
					EventCounts: Counts{},
					Note:        PartNote,
				},
				inst:  map[string]struct{}{},
				accts: map[string]struct{}{},
			}
			groups[day] = group
			order = append(order, day)
		}
		group.part.LineCount++
		switch line.Event.Type {
		case event.TypePriceTick:
			group.part.EventCounts.PriceTick++
		case event.TypeTradeFill:
			group.part.EventCounts.TradeFill++
			qty, err := decimal.NewFromString(line.Event.Quantity)
			if err != nil {
				return nil, fmt.Errorf("line %d quantity: %w", i+1, err)
			}
			price, err := decimal.NewFromString(line.Event.Price)
			if err != nil {
				return nil, fmt.Errorf("line %d price: %w", i+1, err)
			}
			group.qty = group.qty.Add(qty)
			group.notional = group.notional.Add(qty.Mul(price))
		case event.TypePositionUpdate:
			group.part.EventCounts.PositionUpdate++
		default:
			return nil, fmt.Errorf("line %d: unknown event type %q", i+1, line.Event.Type)
		}
		if line.Event.Instrument != "" {
			group.inst[line.Event.Instrument] = struct{}{}
		}
		if line.Event.AccountID != "" {
			group.accts[line.Event.AccountID] = struct{}{}
		}
	}

	parts := make([]Part, 0, len(order))
	for _, day := range order {
		group := groups[day]
		group.part.Instruments = mapKeys(group.inst)
		group.part.Accounts = mapKeys(group.accts)
		group.part.GrossTradeFillQuantity = group.qty.String()
		group.part.GrossTradeFillNotional = group.notional.Round(8).String()
		parts = append(parts, group.part)
	}
	return parts, nil
}

// Merge combines per-object parts into one daily summary.
func Merge(date string, parts []Part, generatedAt time.Time) (Daily, error) {
	daily := Daily{
		Date:          date,
		GeneratedAt:   generatedAt.UTC(),
		SourceObjects: []string{},
		Instruments:   []string{},
		Accounts:      []string{},
		Note:          DailyNote,
	}
	inst := map[string]struct{}{}
	accts := map[string]struct{}{}
	sources := map[string]struct{}{}
	var qty, notional decimal.Decimal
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
		daily.LineCount += part.LineCount
		daily.EventCounts.PriceTick += part.EventCounts.PriceTick
		daily.EventCounts.TradeFill += part.EventCounts.TradeFill
		daily.EventCounts.PositionUpdate += part.EventCounts.PositionUpdate
		for _, name := range part.Instruments {
			inst[name] = struct{}{}
		}
		for _, name := range part.Accounts {
			accts[name] = struct{}{}
		}
		partQty, err := decimal.NewFromString(zeroIfEmpty(part.GrossTradeFillQuantity))
		if err != nil {
			return Daily{}, fmt.Errorf("part %s quantity: %w", part.SourceKey, err)
		}
		partNotional, err := decimal.NewFromString(zeroIfEmpty(part.GrossTradeFillNotional))
		if err != nil {
			return Daily{}, fmt.Errorf("part %s notional: %w", part.SourceKey, err)
		}
		qty = qty.Add(partQty)
		notional = notional.Add(partNotional)
	}
	sort.Strings(daily.SourceObjects)
	daily.Instruments = mapKeys(inst)
	daily.Accounts = mapKeys(accts)
	daily.GrossTradeFillQuantity = qty.String()
	daily.GrossTradeFillNotional = notional.Round(8).String()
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

func zeroIfEmpty(raw string) string {
	if raw == "" {
		return "0"
	}
	return raw
}
