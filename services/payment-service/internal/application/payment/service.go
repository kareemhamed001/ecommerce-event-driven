package payment

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	paymentdomain "github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/domain/payment"
)

type Repository interface {
	SavePayment(ctx context.Context, event events.PaymentProcessedEvent) error
	IsProcessed(ctx context.Context, eventID string) (bool, error)
	MarkProcessed(ctx context.Context, eventID, consumerGroup string) error
}

type Gateway interface {
	Authorize(ctx context.Context, orderID, userID string, amount float64) (paymentdomain.AuthorizationDecision, error)
}

type Service struct {
	repo    Repository
	gateway Gateway
}

type ProcessResult struct {
	Skip          bool
	Payment       events.PaymentProcessedEvent
	FailureNotice *events.PaymentFailedEvent
}

func NewService(repo Repository, gateway Gateway) *Service {
	return &Service{repo: repo, gateway: gateway}
}

func (s *Service) ProcessInventoryReserved(ctx context.Context, in events.InventoryReservedEvent) (ProcessResult, error) {
	if in.Type != events.InventoryEventTypeReserved {
		return ProcessResult{Skip: true}, nil
	}

	if err := paymentdomain.ValidateReservationInput(paymentdomain.ReservationInput{
		OrderID: in.OrderID,
		UserID:  in.UserID,
		Amount:  in.Total,
	}); err != nil {
		return ProcessResult{}, err
	}

	processed, err := s.repo.IsProcessed(ctx, in.EventID)
	if err != nil {
		return ProcessResult{}, err
	}
	if processed {
		return ProcessResult{Skip: true}, nil
	}

	decision, err := s.gateway.Authorize(ctx, in.OrderID, in.UserID, in.Total)
	if err != nil {
		return ProcessResult{}, err
	}
	if !paymentdomain.IsSupportedStatus(decision.Status) {
		return ProcessResult{}, errors.New("gateway returned unsupported status")
	}

	processedEvent := events.PaymentProcessedEvent{
		EventID:   uuid.NewString(),
		OrderID:   in.OrderID,
		UserID:    in.UserID,
		Amount:    in.Total,
		Status:    events.PaymentStatus(decision.Status),
		Timestamp: time.Now(),
	}

	result := ProcessResult{Payment: processedEvent}
	if decision.Status == paymentdomain.StatusFailed {
		reason := decision.Reason
		if reason == "" {
			reason = "payment authorization failed"
		}
		result.FailureNotice = &events.PaymentFailedEvent{
			EventID:   uuid.NewString(),
			OrderID:   in.OrderID,
			UserID:    in.UserID,
			Amount:    in.Total,
			Reason:    reason,
			Timestamp: time.Now(),
		}
	}

	if err := s.repo.SavePayment(ctx, processedEvent); err != nil {
		return ProcessResult{}, err
	}

	return result, nil
}

func (s *Service) MarkProcessed(ctx context.Context, eventID, consumerGroup string) error {
	return s.repo.MarkProcessed(ctx, eventID, consumerGroup)
}
