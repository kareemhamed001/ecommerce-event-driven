package http

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"
)

type Handler struct {
	repo OrderRepository
}

type OrderRepository interface {
	SaveOrderWithOutbox(ctx context.Context, orderID, userID string, total float64, status string, eventID, topic, key string, payload []byte) error
}

func NewRouter(repo OrderRepository) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Logger(), gin.Recovery())

	h := &Handler{repo: repo}

	router.GET("/health", h.Health)
	router.POST("/orders", h.CreateOrder)

	return router
}

func (h *Handler) Health(c *gin.Context) {
	c.String(http.StatusOK, "ok")
}
