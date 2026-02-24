package shipping

import (
	"errors"
	"strings"

	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
)

var (
	ErrInvalidOrderID = errors.New("invalid order id")
	ErrInvalidUserID  = errors.New("invalid user id")
)

type PaymentInput struct {
	OrderID string
	UserID  string
	Status  events.PaymentStatus
}

func ValidatePaymentInput(input PaymentInput) error {
	if input.OrderID == "" {
		return ErrInvalidOrderID
	}
	if input.UserID == "" {
		return ErrInvalidUserID
	}
	return nil
}

func ShouldShip(paymentStatus events.PaymentStatus) bool {
	return paymentStatus == events.PaymentStatusSuccess
}

func BuildTrackingID(orderID string) string {
	return "TRK-" + orderID
}

func DeriveEventID(sourceEventID, suffix string) string {
	base := strings.TrimSpace(sourceEventID)
	if base == "" {
		return ""
	}
	return base + ":" + suffix
}
