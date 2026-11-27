// Package position keeps a running average-cost position for one internal book
// and one fictional instrument.
//
// Quantity is signed: positive is long and negative is short. AveragePrice is
// the average of the open leg and is zero when the position is flat.
// RealizedPnL accumulates currency units. Both AveragePrice and the PnL added
// by a change are rounded to 8 decimal places, half away from zero. A later
// change uses the stored rounded average, not the unrounded rational.
package position

import (
	"errors"

	"github.com/shopspring/decimal"
)

// priceDecimals is the stored scale for average price and realized PnL.
const priceDecimals int32 = 8

// Side is the direction of a quantity change.
type Side string

const (
	// Buy adds positive quantity.
	Buy Side = "buy"
	// Sell adds negative quantity.
	Sell Side = "sell"
)

var (
	// ErrQuantity is returned when the trade quantity is not strictly positive.
	ErrQuantity = errors.New("quantity must be greater than zero")
	// ErrPrice is returned when the trade price is not strictly positive.
	ErrPrice = errors.New("price must be greater than zero")
	// ErrSide is returned when the side is not buy or sell.
	ErrSide = errors.New("side must be buy or sell")
)

// Position is the running state of one book and instrument.
type Position struct {
	Quantity     decimal.Decimal
	AveragePrice decimal.Decimal
	RealizedPnL  decimal.Decimal
}

// Apply returns the position after a fill or administrative update.
// The receiver is not modified.
func (p Position) Apply(side Side, quantity, price decimal.Decimal) (Position, error) {
	if !quantity.IsPositive() {
		return Position{}, ErrQuantity
	}
	if !price.IsPositive() {
		return Position{}, ErrPrice
	}
	delta := quantity
	switch side {
	case Buy:
	case Sell:
		delta = quantity.Neg()
	default:
		return Position{}, ErrSide
	}

	if p.Quantity.IsZero() {
		return Position{
			Quantity:     delta,
			AveragePrice: price.Round(priceDecimals),
			RealizedPnL:  p.RealizedPnL,
		}, nil
	}

	if p.Quantity.Sign() == delta.Sign() {
		newQty := p.Quantity.Add(delta)
		notional := p.Quantity.Abs().Mul(p.AveragePrice).Add(delta.Abs().Mul(price))
		return Position{
			Quantity:     newQty,
			AveragePrice: notional.Div(newQty.Abs()).Round(priceDecimals),
			RealizedPnL:  p.RealizedPnL,
		}, nil
	}

	closeQty := minDecimal(p.Quantity.Abs(), delta.Abs())
	var tradePnL decimal.Decimal
	if p.Quantity.IsPositive() {
		tradePnL = closeQty.Mul(price.Sub(p.AveragePrice))
	} else {
		tradePnL = closeQty.Mul(p.AveragePrice.Sub(price))
	}
	realized := p.RealizedPnL.Add(tradePnL.Round(priceDecimals))
	newQty := p.Quantity.Add(delta)
	if newQty.IsZero() {
		return Position{RealizedPnL: realized}, nil
	}
	if newQty.Sign() == p.Quantity.Sign() {
		return Position{
			Quantity:     newQty,
			AveragePrice: p.AveragePrice,
			RealizedPnL:  realized,
		}, nil
	}
	return Position{
		Quantity:     newQty,
		AveragePrice: price.Round(priceDecimals),
		RealizedPnL:  realized,
	}, nil
}

func minDecimal(a, b decimal.Decimal) decimal.Decimal {
	if a.LessThan(b) {
		return a
	}
	return b
}
