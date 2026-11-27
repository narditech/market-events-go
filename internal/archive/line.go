// Package archive batches accepted events into newline-delimited JSON objects.
package archive

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"

	"github.com/shopspring/decimal"

	"github.com/narditech/market-events-go/internal/event"
)

// Line is one accepted event plus the running position when the event changed one.
type Line struct {
	Event       event.Event   `json:"event"`
	Position    *PositionView `json:"position,omitempty"`
	ProcessedAt time.Time     `json:"processed_at"`
}

// PositionView is the running position stored beside an accepted fill or update.
type PositionView struct {
	AccountID    string          `json:"account_id"`
	Instrument   string          `json:"instrument"`
	Quantity     decimal.Decimal `json:"quantity"`
	AveragePrice decimal.Decimal `json:"average_price"`
	RealizedPnL  decimal.Decimal `json:"realized_pnl"`
}

// Pending is one outbox row waiting to be uploaded.
type Pending struct {
	ID        int64
	EventID   string
	Payload   json.RawMessage
	CreatedAt time.Time
}

// EncodePayloads writes JSON values as newline-delimited JSON.
func EncodePayloads(payloads []json.RawMessage) ([]byte, error) {
	var buf bytes.Buffer
	for _, payload := range payloads {
		payload = bytes.TrimSpace(payload)
		if len(payload) == 0 {
			return nil, errors.New("empty archive payload")
		}
		if !json.Valid(payload) {
			return nil, errors.New("archive payload is not valid json")
		}
		if _, err := buf.Write(payload); err != nil {
			return nil, err
		}
		if err := buf.WriteByte('\n'); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}
