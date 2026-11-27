// Package event defines the fictional market events carried on the lab topic.
package event

import "time"

// Type is the kind of market event.
type Type string

const (
	// TypePriceTick is a fictional instrument price observation.
	TypePriceTick Type = "price_tick"
	// TypeTradeFill is a fictional fill against an internal book.
	TypeTradeFill Type = "trade_fill"
	// TypePositionUpdate is an administrative quantity change on an internal book.
	TypePositionUpdate Type = "position_update"
)

// Side is the direction of a fill or position update.
type Side string

const (
	// SideBuy increases a long position or covers a short.
	SideBuy Side = "buy"
	// SideSell decreases a long position or opens a short.
	SideSell Side = "sell"
)

const (
	// ReasonTransferIn books quantity into an internal book.
	ReasonTransferIn = "transfer_in"
	// ReasonTransferOut books quantity out of an internal book.
	ReasonTransferOut = "transfer_out"
	// ReasonCorrection adjusts an internal book without a transfer direction.
	ReasonCorrection = "correction"
)

// Event is one fictional market, fill, or position message.
// Decimal amounts are strings so the JSON does not pick up binary floating point.
type Event struct {
	ID         string    `json:"id"`
	Type       Type      `json:"type"`
	OccurredAt time.Time `json:"occurred_at"`
	Instrument string    `json:"instrument"`
	Price      string    `json:"price,omitempty"`
	AccountID  string    `json:"account_id,omitempty"`
	Side       Side      `json:"side,omitempty"`
	Quantity   string    `json:"quantity,omitempty"`
	Reason     string    `json:"reason,omitempty"`
}
