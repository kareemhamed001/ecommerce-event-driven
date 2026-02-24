package shipping

import (
	"context"
	"time"

	"github.com/google/uuid"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	shippingdomain "github.com/kareemhamed001/ecommerce-event-driven/services/shipping-service/internal/domain/shipping"
)

type Repository interface {
	SaveRequested(ctx context.Context, event events.ShippingRequestedEvent) error
	SaveCompleted(ctx context.Context, event events.ShippingCompletedEvent) error
	IsProcessed(ctx context.Context, eventID, consumerGroup string) (bool, error)
	MarkProcessed(ctx context.Context, eventID, consumerGroup string) error
}

type Service struct {
	repo Repository
}

type ProcessResult struct {
	Skip         bool
	Requested    events.ShippingRequestedEvent
	Completed    events.ShippingCompletedEvent
	Notification events.ShippingStatusEvent
}

func NewService(repo Repository) *Service {
	return &Service{repo: repo}
}

func (s *Service) ProcessPayment(ctx context.Context, payment events.PaymentProcessedEvent) (ProcessResult, error) {
	if err := shippingdomain.ValidatePaymentInput(shippingdomain.PaymentInput{
		OrderID: payment.OrderID,
		UserID:  payment.UserID,
		Status:  payment.Status,
	}); err != nil {
		return ProcessResult{}, err
	}

	if !shippingdomain.ShouldShip(payment.Status) {
		return ProcessResult{Skip: true}, nil
	}

	requestedID := shippingdomain.DeriveEventID(payment.EventID, "shipping_requested")
	if requestedID == "" {
		requestedID = uuid.NewString()
	}
	completedID := shippingdomain.DeriveEventID(payment.EventID, "shipping_completed")
	if completedID == "" {
		completedID = uuid.NewString()
	}
	notificationID := shippingdomain.DeriveEventID(payment.EventID, "shipping_notification")
	if notificationID == "" {
		notificationID = uuid.NewString()
	}

	requested := events.ShippingRequestedEvent{
		EventID:   requestedID,
		OrderID:   payment.OrderID,
		UserID:    payment.UserID,
		Address:   "Default customer address",
		Items:     nil,
		Timestamp: time.Now(),
	}
	if err := s.repo.SaveRequested(ctx, requested); err != nil {
		return ProcessResult{}, err
	}

	trackingID := shippingdomain.BuildTrackingID(payment.OrderID)
	completed := events.ShippingCompletedEvent{
		EventID:    completedID,
		OrderID:    payment.OrderID,
		TrackingID: trackingID,
		Timestamp:  time.Now(),
	}
	if err := s.repo.SaveCompleted(ctx, completed); err != nil {
		return ProcessResult{}, err
	}

	notification := events.ShippingStatusEvent{
		EventID:    notificationID,
		OrderID:    payment.OrderID,
		UserID:     payment.UserID,
		Status:     events.ShippingStatusShipped,
		TrackingID: trackingID,
		Timestamp:  time.Now(),
	}

	return ProcessResult{
		Requested:    requested,
		Completed:    completed,
		Notification: notification,
	}, nil
}

func (s *Service) IsProcessed(ctx context.Context, eventID, consumerGroup string) (bool, error) {
	return s.repo.IsProcessed(ctx, eventID, consumerGroup)
}

func (s *Service) MarkProcessed(ctx context.Context, eventID, consumerGroup string) error {
	return s.repo.MarkProcessed(ctx, eventID, consumerGroup)
}
