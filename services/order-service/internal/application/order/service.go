package order

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	orderdomain "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/domain/order"
)

var ErrInvalidInventoryOutcome = errors.New("invalid inventory outcome")

type Repository interface {
	SaveOrderWithOutbox(ctx context.Context, orderID, userID string, total float64, status string, eventID, topic, key string, payload []byte) error
	UpdateOrderStatus(ctx context.Context, orderID, status string) error
	GetOrderByID(ctx context.Context, orderID string) (string, string, float64, string, time.Time, error)
}

type CreateOrderItem struct {
	ProductID string
	Quantity  int
	Price     float64
}

type CreateOrderResult struct {
	OrderID string
	Status  orderdomain.Status
}

type OrderView struct {
	OrderID   string
	UserID    string
	Total     float64
	Status    orderdomain.Status
	CreatedAt time.Time
}

type Service struct {
	repo Repository
}

func NewService(repo Repository) *Service {
	return &Service{repo: repo}
}

func (s *Service) CreateOrder(ctx context.Context, userID string, items []CreateOrderItem) (CreateOrderResult, error) {
	domainItems := make([]orderdomain.Item, 0, len(items))
	eventItems := make([]events.OrderItem, 0, len(items))
	for _, item := range items {
		domainItems = append(domainItems, orderdomain.Item{
			ProductID: item.ProductID,
			Quantity:  item.Quantity,
			Price:     item.Price,
		})
		eventItems = append(eventItems, events.OrderItem{
			ProductID: item.ProductID,
			Quantity:  item.Quantity,
			Price:     item.Price,
		})
	}

	total, err := orderdomain.ValidateAndTotal(userID, domainItems)
	if err != nil {
		return CreateOrderResult{}, err
	}

	orderID := uuid.NewString()
	event := events.OrderCreatedEvent{
		EventID:   uuid.NewString(),
		OrderID:   orderID,
		UserID:    userID,
		Items:     eventItems,
		Total:     total,
		Timestamp: time.Now(),
	}
	message := events.Message[events.OrderCreatedEvent]{
		Envelope: events.EventEnvelope{
			EventID:       event.EventID,
			EventType:     "OrderCreatedEvent",
			EventVersion:  "v1",
			OccurredAt:    time.Now().UTC(),
			Producer:      "order-service",
			CorrelationID: orderID,
			CausationID:   event.EventID,
		},
		Payload: event,
	}

	payload, err := json.Marshal(message)
	if err != nil {
		return CreateOrderResult{}, err
	}

	if err := s.repo.SaveOrderWithOutbox(
		ctx,
		orderID,
		userID,
		total,
		string(orderdomain.StatusPendingStock),
		event.EventID,
		topics.Orders,
		orderID,
		payload,
	); err != nil {
		return CreateOrderResult{}, err
	}

	return CreateOrderResult{
		OrderID: orderID,
		Status:  orderdomain.StatusPendingStock,
	}, nil
}

func (s *Service) GetOrder(ctx context.Context, orderID string) (OrderView, error) {
	rowOrderID, rowUserID, rowTotal, rowStatus, rowCreatedAt, err := s.repo.GetOrderByID(ctx, orderID)
	if err != nil {
		return OrderView{}, err
	}

	return OrderView{
		OrderID:   rowOrderID,
		UserID:    rowUserID,
		Total:     rowTotal,
		Status:    orderdomain.Status(rowStatus),
		CreatedAt: rowCreatedAt,
	}, nil
}

func (s *Service) HandleInventoryOutcome(ctx context.Context, outcomeType, orderID string) error {
	var targetStatus orderdomain.Status
	switch outcomeType {
	case events.InventoryEventTypeReserved:
		targetStatus = orderdomain.StatusConfirmed
	case events.InventoryEventTypeRejected:
		targetStatus = orderdomain.StatusRejectedNoStock
	default:
		return ErrInvalidInventoryOutcome
	}

	_, _, _, currentStatusRaw, _, err := s.repo.GetOrderByID(ctx, orderID)
	if err != nil {
		if errors.Is(err, orderdomain.ErrOrderNotFound) {
			return nil
		}
		return err
	}

	currentStatus, ok := orderdomain.ParseStatus(currentStatusRaw)
	if !ok {
		return nil
	}

	if !orderdomain.CanTransition(currentStatus, targetStatus) {
		return nil
	}

	return s.repo.UpdateOrderStatus(ctx, orderID, string(targetStatus))
}
