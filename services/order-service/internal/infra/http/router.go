package http

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	orderapp "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/application/order"
	orderdomain "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/domain/order"
)

type Handler struct {
	app *orderapp.Service
}

type OrderRepository interface {
	SaveOrderWithOutbox(ctx context.Context, orderID, userID string, total float64, status string, eventID, topic, key string, payload []byte) error
	UpdateOrderStatus(ctx context.Context, orderID, status string) error
	GetOrderByID(ctx context.Context, orderID string) (string, string, float64, string, time.Time, error)
}

func NewRouter(repo OrderRepository) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Logger(), gin.Recovery())

	h := &Handler{app: orderapp.NewService(repo)}

	router.GET("/health", h.Health)
	router.POST("/orders", h.CreateOrder)
	router.GET("/orders/:id", h.GetOrder)

	return router
}

func (h *Handler) Health(c *gin.Context) {
	c.String(http.StatusOK, "ok")
}

func normalizeStatus(status orderdomain.Status) string {
	return strings.ToLower(string(status))
}
