package events

import (
	"time"
)

const (
	InventoryEventTypeReserved = "inventory_reserved"
	InventoryEventTypeRejected = "inventory_rejected"
)

type InventoryReservedEvent struct {
	Type      string      `json:"type"`
	EventID   string      `json:"event_id"`
	OrderID   string      `json:"order_id"`
	UserID    string      `json:"user_id"`
	Items     []OrderItem `json:"items"`
	Total     float64     `json:"total"`
	Timestamp time.Time   `json:"timestamp"`
}

type InventoryRejectedEvent struct {
	Type      string      `json:"type"`
	EventID   string      `json:"event_id"`
	OrderID   string      `json:"order_id"`
	UserID    string      `json:"user_id"`
	Items     []OrderItem `json:"items"`
	Total     float64     `json:"total"`
	Reason    string      `json:"reason"`
	Timestamp time.Time   `json:"timestamp"`
}

type InventoryReleasedEvent struct {
	EventID   string    `json:"event_id"`
	OrderID   string    `json:"order_id"`
	ProductID string    `json:"product_id"`
	Quantity  int       `json:"quantity"`
	Timestamp time.Time `json:"timestamp"`
}

type InventoryLowEvent struct {
	EventID    string    `json:"event_id"`
	ProductID  string    `json:"product_id"`
	CurrentQty int       `json:"current_quantity"`
	Threshold  int       `json:"threshold"`
	Timestamp  time.Time `json:"timestamp"`
}
