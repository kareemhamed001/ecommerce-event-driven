package notification

import (
	"context"

	notificationdomain "github.com/kareemhamed001/ecommerce-event-driven/services/notification-service/internal/domain/notification"
)

type Repository interface {
	SaveNotification(ctx context.Context, topic, key, payload string) error
	IsProcessed(ctx context.Context, eventID, consumerGroup string) (bool, error)
	MarkProcessed(ctx context.Context, eventID, consumerGroup string) error
}

type Service struct {
	repository Repository
}

func NewService(repository Repository) *Service {
	return &Service{repository: repository}
}

func (s *Service) ProcessMessage(ctx context.Context, eventID, consumerGroup, topic, key string, payload []byte) error {
	message, err := notificationdomain.NewMessage(topic, key, string(payload))
	if err != nil {
		return err
	}

	processed, err := s.repository.IsProcessed(ctx, eventID, consumerGroup)
	if err != nil {
		return err
	}
	if processed {
		return nil
	}

	if err := s.repository.SaveNotification(ctx, message.Topic, message.Key, message.Payload); err != nil {
		return err
	}

	return s.repository.MarkProcessed(ctx, eventID, consumerGroup)
}
