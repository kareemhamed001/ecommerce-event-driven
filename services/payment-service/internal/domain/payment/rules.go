package payment

import "errors"

type Status string

const (
	StatusSuccess Status = "success"
	StatusFailed  Status = "failed"
)

var (
	ErrInvalidOrderID = errors.New("invalid order id")
	ErrInvalidUserID  = errors.New("invalid user id")
	ErrInvalidAmount  = errors.New("invalid amount")
)

type AuthorizationDecision struct {
	Status Status
	Reason string
}

type ReservationInput struct {
	OrderID string
	UserID  string
	Amount  float64
}

func ValidateReservationInput(input ReservationInput) error {
	if input.OrderID == "" {
		return ErrInvalidOrderID
	}
	if input.UserID == "" {
		return ErrInvalidUserID
	}
	if input.Amount < 0 {
		return ErrInvalidAmount
	}
	return nil
}

func IsSupportedStatus(status Status) bool {
	return status == StatusSuccess || status == StatusFailed
}
