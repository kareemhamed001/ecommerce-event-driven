package order

import (
	"errors"
	"strings"
)

type Status string

const (
	StatusPendingStock    Status = "PENDING_STOCK"
	StatusConfirmed       Status = "CONFIRMED"
	StatusRejectedNoStock Status = "REJECTED_NO_STOCK"
)

var (
	ErrInvalidUserID = errors.New("invalid user id")
	ErrInvalidItems  = errors.New("invalid order items")
	ErrOrderNotFound = errors.New("order not found")
)

type Item struct {
	ProductID string
	Quantity  int
	Price     float64
}

func ValidateAndTotal(userID string, items []Item) (float64, error) {
	if strings.TrimSpace(userID) == "" {
		return 0, ErrInvalidUserID
	}

	if len(items) == 0 {
		return 0, ErrInvalidItems
	}

	total := 0.0
	for _, item := range items {
		if strings.TrimSpace(item.ProductID) == "" || item.Quantity <= 0 || item.Price < 0 {
			return 0, ErrInvalidItems
		}
		total += item.Price * float64(item.Quantity)
	}

	return total, nil
}

func ParseStatus(value string) (Status, bool) {
	status := Status(value)
	switch status {
	case StatusPendingStock, StatusConfirmed, StatusRejectedNoStock:
		return status, true
	default:
		return "", false
	}
}

func CanTransition(fromStatus, toStatus Status) bool {
	if fromStatus == toStatus {
		return true
	}

	switch fromStatus {
	case StatusPendingStock:
		return toStatus == StatusConfirmed || toStatus == StatusRejectedNoStock
	case StatusConfirmed, StatusRejectedNoStock:
		return false
	default:
		return false
	}
}
