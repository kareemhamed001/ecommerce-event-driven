package bootstrap

import (
	"context"

	notificationmongo "github.com/kareemhamed001/ecommerce-event-driven/services/notification-service/internal/infra/persistence/mongo"
)

type notificationRepositoryAdapter struct {
	repository *notificationmongo.NotificationRepository
}

func newNotificationRepositoryAdapter(repository *notificationmongo.NotificationRepository) *notificationRepositoryAdapter {
	return &notificationRepositoryAdapter{repository: repository}
}

func (a *notificationRepositoryAdapter) SaveNotification(ctx context.Context, topic, key, payload string) error {
	return a.repository.SaveNotification(ctx, topic, key, payload)
}

func (a *notificationRepositoryAdapter) IsProcessed(ctx context.Context, eventID, consumerGroup string) (bool, error) {
	return a.repository.IsProcessed(ctx, eventID, consumerGroup)
}

func (a *notificationRepositoryAdapter) MarkProcessed(ctx context.Context, eventID, consumerGroup string) error {
	return a.repository.MarkProcessed(ctx, eventID, consumerGroup)
}
