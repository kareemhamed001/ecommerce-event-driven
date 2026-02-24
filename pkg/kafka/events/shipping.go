package events

import (
	"time"
)

type ShippingStatus string

const (
	ShippingStatusShipped ShippingStatus = "shipped"
)

type ShippingRequestedEvent struct {
	EventID   string         `json:"event_id"`
	OrderID   string         `json:"order_id"`
	UserID    string         `json:"user_id"`
	Address   string         `json:"address"`
	Items     []ShippingItem `json:"items"`
	Timestamp time.Time      `json:"timestamp"`
}

type ShippingItem struct {
	ProductID string `json:"product_id"`
	Quantity  int    `json:"quantity"`
}

type ShippingCompletedEvent struct {
	EventID    string    `json:"event_id"`
	OrderID    string    `json:"order_id"`
	TrackingID string    `json:"tracking_id"`
	Timestamp  time.Time `json:"timestamp"`
}

type ShippingStatusEvent struct {
	EventID    string         `json:"event_id"`
	OrderID    string         `json:"order_id"`
	UserID     string         `json:"user_id"`
	Status     ShippingStatus `json:"status"`
	TrackingID string         `json:"tracking_id"`
	Timestamp  time.Time      `json:"timestamp"`
}
