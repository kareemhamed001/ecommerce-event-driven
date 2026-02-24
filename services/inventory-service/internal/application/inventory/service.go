package inventory

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	inventorydomain "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/domain/inventory"
)

var ErrProductExists = errors.New("product already exists")

type Product struct {
	ProductID string
	Name      string
	Stock     int
	CreatedAt time.Time
	UpdatedAt time.Time
}

type ReservationOutcome struct {
	Skip     bool
	Reserved bool
	Reason   string
}

type Repository interface {
	Reserve(ctx context.Context, orderID string, items []events.OrderItem) (bool, error)
	IsEventProcessed(ctx context.Context, eventID string) (bool, error)
	MarkEventProcessed(ctx context.Context, eventID string) error
	CreateProduct(ctx context.Context, productID, name string, stock int) (Product, error)
	UpdateProduct(ctx context.Context, productID, name string, stock int) (Product, error)
	DeleteProduct(ctx context.Context, productID string) error
	GetProduct(ctx context.Context, productID string) (Product, error)
	ListProducts(ctx context.Context) ([]Product, error)
	SetStock(ctx context.Context, productID string, quantity int) error
	AddStock(ctx context.Context, productID string, quantity int) (int, error)
	GetStock(ctx context.Context, productID string) (int, error)
}

type Service struct {
	repo Repository
}

func NewService(repo Repository) *Service {
	return &Service{repo: repo}
}

func (s *Service) CreateProduct(ctx context.Context, productID, name string, stock int) (Product, error) {
	if err := inventorydomain.ValidateProduct(productID, name, stock); err != nil {
		return Product{}, err
	}
	return s.repo.CreateProduct(ctx, strings.TrimSpace(productID), strings.TrimSpace(name), stock)
}

func (s *Service) UpdateProduct(ctx context.Context, productID, name string, stock int) (Product, error) {
	if err := inventorydomain.ValidateProduct(productID, name, stock); err != nil {
		return Product{}, err
	}
	return s.repo.UpdateProduct(ctx, strings.TrimSpace(productID), strings.TrimSpace(name), stock)
}

func (s *Service) DeleteProduct(ctx context.Context, productID string) error {
	if strings.TrimSpace(productID) == "" {
		return inventorydomain.ErrInvalidProductID
	}
	return s.repo.DeleteProduct(ctx, strings.TrimSpace(productID))
}

func (s *Service) GetProduct(ctx context.Context, productID string) (Product, error) {
	if strings.TrimSpace(productID) == "" {
		return Product{}, inventorydomain.ErrInvalidProductID
	}
	return s.repo.GetProduct(ctx, strings.TrimSpace(productID))
}

func (s *Service) ListProducts(ctx context.Context) ([]Product, error) {
	return s.repo.ListProducts(ctx)
}

func (s *Service) SetStock(ctx context.Context, productID string, quantity int) error {
	if err := inventorydomain.ValidateStockSet(productID, quantity); err != nil {
		return err
	}
	return s.repo.SetStock(ctx, strings.TrimSpace(productID), quantity)
}

func (s *Service) AddStock(ctx context.Context, productID string, quantity int) (int, error) {
	if err := inventorydomain.ValidateStockAdd(productID, quantity); err != nil {
		return 0, err
	}
	return s.repo.AddStock(ctx, strings.TrimSpace(productID), quantity)
}

func (s *Service) GetStock(ctx context.Context, productID string) (int, error) {
	if strings.TrimSpace(productID) == "" {
		return 0, inventorydomain.ErrInvalidProductID
	}
	return s.repo.GetStock(ctx, strings.TrimSpace(productID))
}

func (s *Service) ProcessOrderCreated(ctx context.Context, event events.OrderCreatedEvent) (ReservationOutcome, error) {
	processed, err := s.repo.IsEventProcessed(ctx, event.EventID)
	if err != nil {
		return ReservationOutcome{}, err
	}
	if processed {
		return ReservationOutcome{Skip: true}, nil
	}

	ok, err := s.repo.Reserve(ctx, event.OrderID, event.Items)
	if err != nil {
		return ReservationOutcome{}, err
	}

	if err := s.repo.MarkEventProcessed(ctx, event.EventID); err != nil {
		return ReservationOutcome{}, err
	}

	if !ok {
		return ReservationOutcome{Reserved: false, Reason: "insufficient_stock"}, nil
	}

	return ReservationOutcome{Reserved: true}, nil
}

func BuildReservedEvent(event events.OrderCreatedEvent) events.InventoryReservedEvent {
	return events.InventoryReservedEvent{
		Type:      events.InventoryEventTypeReserved,
		EventID:   uuid.NewString(),
		OrderID:   event.OrderID,
		UserID:    event.UserID,
		Items:     event.Items,
		Total:     event.Total,
		Timestamp: time.Now(),
	}
}

func BuildRejectedEvent(event events.OrderCreatedEvent, reason string) events.InventoryRejectedEvent {
	return events.InventoryRejectedEvent{
		Type:      events.InventoryEventTypeRejected,
		EventID:   uuid.NewString(),
		OrderID:   event.OrderID,
		UserID:    event.UserID,
		Items:     event.Items,
		Total:     event.Total,
		Reason:    reason,
		Timestamp: time.Now(),
	}
}
