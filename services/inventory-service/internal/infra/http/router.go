package http

import (
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	inventoryapp "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/application/inventory"
	inventorydomain "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/domain/inventory"
	"gorm.io/gorm"
)

type Handler struct {
	app *inventoryapp.Service
}

type stockRequest struct {
	ProductID string `json:"product_id"`
	Quantity  int    `json:"quantity"`
}

type productRequest struct {
	ProductID string `json:"product_id"`
	Name      string `json:"name"`
	Stock     int    `json:"stock"`
}

type stockResponse struct {
	ProductID string `json:"product_id"`
	Stock     int    `json:"stock"`
}

func NewRouter(app *inventoryapp.Service) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Logger(), gin.Recovery())

	h := &Handler{app: app}
	router.GET("/health", h.Health)
	router.POST("/inventory/products", h.CreateProduct)
	router.GET("/inventory/products", h.ListProducts)
	router.GET("/inventory/products/:product_id", h.GetProduct)
	router.PUT("/inventory/products/:product_id", h.UpdateProduct)
	router.DELETE("/inventory/products/:product_id", h.DeleteProduct)
	router.POST("/inventory/stock/set", h.SetStock)
	router.POST("/inventory/stock/add", h.AddStock)
	router.GET("/inventory/stock/:product_id", h.GetStock)

	return router
}

func (h *Handler) Health(c *gin.Context) {
	c.String(http.StatusOK, "ok")
}

func (h *Handler) CreateProduct(c *gin.Context) {
	var req productRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON payload"})
		return
	}

	req.ProductID = strings.TrimSpace(req.ProductID)
	req.Name = strings.TrimSpace(req.Name)
	if req.ProductID == "" || req.Name == "" || req.Stock < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid product payload"})
		return
	}

	product, err := h.app.CreateProduct(c.Request.Context(), req.ProductID, req.Name, req.Stock)
	if err != nil {
		if errors.Is(err, inventoryapp.ErrProductExists) {
			c.JSON(http.StatusConflict, gin.H{"error": "product already exists"})
			return
		}
		if errors.Is(err, inventorydomain.ErrInvalidProductID) || errors.Is(err, inventorydomain.ErrInvalidName) || errors.Is(err, inventorydomain.ErrInvalidStock) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid product payload"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not create product"})
		return
	}

	c.JSON(http.StatusCreated, product)
}

func (h *Handler) ListProducts(c *gin.Context) {
	products, err := h.app.ListProducts(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not list products"})
		return
	}

	c.JSON(http.StatusOK, products)
}

func (h *Handler) GetProduct(c *gin.Context) {
	productID := strings.TrimSpace(c.Param("product_id"))
	if productID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "product_id is required"})
		return
	}

	product, err := h.app.GetProduct(c.Request.Context(), productID)
	if err != nil {
		if errors.Is(err, inventorydomain.ErrInvalidProductID) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "product_id is required"})
			return
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "product not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not fetch product"})
		return
	}

	c.JSON(http.StatusOK, product)
}

func (h *Handler) UpdateProduct(c *gin.Context) {
	productID := strings.TrimSpace(c.Param("product_id"))
	if productID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "product_id is required"})
		return
	}

	var req productRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON payload"})
		return
	}

	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || req.Stock < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid product payload"})
		return
	}

	product, err := h.app.UpdateProduct(c.Request.Context(), productID, req.Name, req.Stock)
	if err != nil {
		if errors.Is(err, inventorydomain.ErrInvalidProductID) || errors.Is(err, inventorydomain.ErrInvalidName) || errors.Is(err, inventorydomain.ErrInvalidStock) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid product payload"})
			return
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "product not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not update product"})
		return
	}

	c.JSON(http.StatusOK, product)
}

func (h *Handler) DeleteProduct(c *gin.Context) {
	productID := strings.TrimSpace(c.Param("product_id"))
	if productID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "product_id is required"})
		return
	}

	if err := h.app.DeleteProduct(c.Request.Context(), productID); err != nil {
		if errors.Is(err, inventorydomain.ErrInvalidProductID) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "product_id is required"})
			return
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "product not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not delete product"})
		return
	}

	c.Status(http.StatusNoContent)
}

func (h *Handler) SetStock(c *gin.Context) {
	var req stockRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON payload"})
		return
	}

	req.ProductID = strings.TrimSpace(req.ProductID)
	if req.ProductID == "" || req.Quantity < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid stock payload"})
		return
	}

	if err := h.app.SetStock(c.Request.Context(), req.ProductID, req.Quantity); err != nil {
		if errors.Is(err, inventorydomain.ErrInvalidProductID) || errors.Is(err, inventorydomain.ErrInvalidStock) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid stock payload"})
			return
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "product not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not set stock"})
		return
	}

	c.JSON(http.StatusOK, stockResponse{ProductID: req.ProductID, Stock: req.Quantity})
}

func (h *Handler) AddStock(c *gin.Context) {
	var req stockRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON payload"})
		return
	}

	req.ProductID = strings.TrimSpace(req.ProductID)
	if req.ProductID == "" || req.Quantity <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid stock payload"})
		return
	}

	stock, err := h.app.AddStock(c.Request.Context(), req.ProductID, req.Quantity)
	if err != nil {
		if errors.Is(err, inventorydomain.ErrInvalidProductID) || errors.Is(err, inventorydomain.ErrInvalidStock) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid stock payload"})
			return
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "product not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not add stock"})
		return
	}

	c.JSON(http.StatusOK, stockResponse{ProductID: req.ProductID, Stock: stock})
}

func (h *Handler) GetStock(c *gin.Context) {
	productID := strings.TrimSpace(c.Param("product_id"))
	if productID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "product_id is required"})
		return
	}

	stock, err := h.app.GetStock(c.Request.Context(), productID)
	if err != nil {
		if errors.Is(err, inventorydomain.ErrInvalidProductID) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "product_id is required"})
			return
		}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "product not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not fetch stock"})
		return
	}

	c.JSON(http.StatusOK, stockResponse{ProductID: productID, Stock: stock})
}
