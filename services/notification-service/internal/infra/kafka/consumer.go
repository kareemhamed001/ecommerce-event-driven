package kafka

import (
	"context"
	"log"

	"github.com/Shopify/sarama"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	notificationmongo "github.com/kareemhamed001/ecommerce-event-driven/services/notification-service/internal/infra/persistence/mongo"
)

const groupID = "notification-service-group"

type Consumer struct {
	group sarama.ConsumerGroup
	repo  *notificationmongo.NotificationRepository
}

type notificationHandler struct {
	repo *notificationmongo.NotificationRepository
}

func NewConsumer(broker string, repo *notificationmongo.NotificationRepository) (*Consumer, error) {
	group, err := client.NewConsumerGroup([]string{broker}, groupID)
	if err != nil {
		return nil, err
	}
	return &Consumer{group: group, repo: repo}, nil
}

func (c *Consumer) Consume(ctx context.Context) error {
	handler := &notificationHandler{repo: c.repo}

	for {
		if err := c.group.Consume(ctx, []string{topics.Notifications, topics.Shipping}, handler); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (h *notificationHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *notificationHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *notificationHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		log.Printf("notification: topic=%s key=%s payload=%s", msg.Topic, string(msg.Key), string(msg.Value))
		if err := h.repo.SaveNotification(context.Background(), msg.Topic, string(msg.Key), string(msg.Value)); err != nil {
			log.Printf("notification: failed to persist message: %v", err)
		}
		sess.MarkMessage(msg, "")
	}
	return nil
}

func (c *Consumer) Close() error {
	return c.group.Close()
}
