package http

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
)

type createOrderRequest struct {
	UserID string             `json:"user_id"`
	Items  []events.OrderItem `json:"items"`
}

type createOrderResponse struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
}

func (h *Handler) CreateOrder(c *gin.Context) {
	var req createOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON payload"})
		return
	}

	if strings.TrimSpace(req.UserID) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "user_id is required"})
		return
	}

	if len(req.Items) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "at least one item is required"})
		return
	}

	total := 0.0
	for _, item := range req.Items {
		if strings.TrimSpace(item.ProductID) == "" || item.Quantity <= 0 || item.Price < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid item payload"})
			return
		}
		total += item.Price * float64(item.Quantity)
	}

	orderID := uuid.NewString()
	event := events.OrderCreatedEvent{
		EventID:   uuid.NewString(),
		OrderID:   orderID,
		UserID:    req.UserID,
		Items:     req.Items,
		Total:     total,
		Timestamp: time.Now(),
	}

	payload, err := json.Marshal(event)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not encode order event"})
		return
	}

	if err := h.repo.SaveOrderWithOutbox(c.Request.Context(), orderID, req.UserID, total, "CREATED", event.EventID, topics.Orders, orderID, payload); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not persist order"})
		return
	}

	c.JSON(http.StatusCreated, createOrderResponse{
		OrderID: orderID,
		Status:  "created",
	})
}
