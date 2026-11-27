package event

import (
	"regexp"
	"time"

	"github.com/shopspring/decimal"
)

// skew is how far ahead of the local clock an event may be stamped.
const skew = 5 * time.Minute

var (
	idPattern         = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)
	instrumentPattern = regexp.MustCompile(`^[A-Z][A-Z0-9-]{1,31}$`)
	accountPattern    = regexp.MustCompile(`^BOOK-[A-Z0-9-]{1,24}$`)
	decimalPattern    = regexp.MustCompile(`^(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,8})?$`)
)

// ValidationError is a rejected event field.
type ValidationError struct {
	Field   string
	Message string
}

// Error implements error.
func (e *ValidationError) Error() string {
	return e.Field + ": " + e.Message
}

// Validate checks a fictional event before it is allowed to change state.
func Validate(e Event) error {
	if !idPattern.MatchString(e.ID) {
		return invalid("id", "must be 8 to 64 characters of letters, digits, underscore, or hyphen")
	}
	switch e.Type {
	case TypePriceTick, TypeTradeFill, TypePositionUpdate:
	default:
		return invalid("type", "must be price_tick, trade_fill, or position_update")
	}
	if e.OccurredAt.IsZero() {
		return invalid("occurred_at", "must be set")
	}
	if e.OccurredAt.After(time.Now().Add(skew)) {
		return invalid("occurred_at", "must not be more than 5 minutes in the future")
	}
	if !instrumentPattern.MatchString(e.Instrument) {
		return invalid("instrument", "must be 2 to 32 uppercase letters, digits, or hyphens")
	}
	switch e.Type {
	case TypePriceTick:
		return validatePriceTick(e)
	case TypeTradeFill:
		return validateTradeFill(e)
	default:
		return validatePositionUpdate(e)
	}
}

func validatePriceTick(e Event) error {
	if err := requirePositiveDecimal("price", e.Price); err != nil {
		return err
	}
	if e.AccountID != "" {
		return invalid("account_id", "must be empty for a price tick")
	}
	if e.Side != "" {
		return invalid("side", "must be empty for a price tick")
	}
	if e.Quantity != "" {
		return invalid("quantity", "must be empty for a price tick")
	}
	if e.Reason != "" {
		return invalid("reason", "must be empty for a price tick")
	}
	return nil
}

func validateTradeFill(e Event) error {
	if err := requireAccount(e.AccountID); err != nil {
		return err
	}
	if err := requireSide(e.Side); err != nil {
		return err
	}
	if err := requirePositiveDecimal("quantity", e.Quantity); err != nil {
		return err
	}
	if err := requirePositiveDecimal("price", e.Price); err != nil {
		return err
	}
	if e.Reason != "" {
		return invalid("reason", "must be empty for a trade fill")
	}
	return nil
}

func validatePositionUpdate(e Event) error {
	if err := requireAccount(e.AccountID); err != nil {
		return err
	}
	if err := requireSide(e.Side); err != nil {
		return err
	}
	if err := requirePositiveDecimal("quantity", e.Quantity); err != nil {
		return err
	}
	if err := requirePositiveDecimal("price", e.Price); err != nil {
		return err
	}
	switch e.Reason {
	case ReasonTransferIn:
		if e.Side != SideBuy {
			return invalid("side", "transfer_in requires buy")
		}
	case ReasonTransferOut:
		if e.Side != SideSell {
			return invalid("side", "transfer_out requires sell")
		}
	case ReasonCorrection:
	default:
		return invalid("reason", "must be transfer_in, transfer_out, or correction")
	}
	return nil
}

func requireAccount(accountID string) error {
	if !accountPattern.MatchString(accountID) {
		return invalid("account_id", "must be an internal book id such as BOOK-NORTH")
	}
	return nil
}

func requireSide(side Side) error {
	if side != SideBuy && side != SideSell {
		return invalid("side", "must be buy or sell")
	}
	return nil
}

func requirePositiveDecimal(field, raw string) error {
	if !decimalPattern.MatchString(raw) {
		return invalid(field, "must be a positive decimal with at most 8 fractional digits")
	}
	amount, err := decimal.NewFromString(raw)
	if err != nil || !amount.IsPositive() {
		return invalid(field, "must be greater than zero")
	}
	return nil
}

func invalid(field, message string) error {
	return &ValidationError{Field: field, Message: message}
}
