package http

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	orderapp "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/application/order"
	orderdomain "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/domain/order"
)

type createOrderRequest struct {
	UserID string             `json:"user_id"`
	Items  []events.OrderItem `json:"items"`
}

type createOrderResponse struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
}

type getOrderResponse struct {
	OrderID   string    `json:"order_id"`
	UserID    string    `json:"user_id"`
	Total     float64   `json:"total"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

func (h *Handler) CreateOrder(c *gin.Context) {
	var req createOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON payload"})
		return
	}

	items := make([]orderapp.CreateOrderItem, 0, len(req.Items))
	for _, item := range req.Items {
		items = append(items, orderapp.CreateOrderItem{
			ProductID: item.ProductID,
			Quantity:  item.Quantity,
			Price:     item.Price,
		})
	}

	result, err := h.app.CreateOrder(c.Request.Context(), req.UserID, items)
	if err != nil {
		if errors.Is(err, orderdomain.ErrInvalidUserID) || errors.Is(err, orderdomain.ErrInvalidItems) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid order payload"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not persist order"})
		return
	}

	c.JSON(http.StatusCreated, createOrderResponse{
		OrderID: result.OrderID,
		Status:  normalizeStatus(result.Status),
	})
}

func (h *Handler) GetOrder(c *gin.Context) {
	orderID := strings.TrimSpace(c.Param("id"))
	if orderID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "order id is required"})
		return
	}

	orderView, err := h.app.GetOrder(c.Request.Context(), orderID)
	if err != nil {
		if errors.Is(err, orderdomain.ErrOrderNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not fetch order"})
		return
	}

	c.JSON(http.StatusOK, getOrderResponse{
		OrderID:   orderView.OrderID,
		UserID:    orderView.UserID,
		Total:     orderView.Total,
		Status:    normalizeStatus(orderView.Status),
		CreatedAt: orderView.CreatedAt,
	})
}
