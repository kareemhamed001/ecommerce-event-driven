package kafka

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"time"

	"github.com/Shopify/sarama"
	"github.com/google/uuid"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	paymentpostgres "github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/infra/persistence/postgres"
)

const groupID = "payment-service-group"

type Consumer struct {
	group    sarama.ConsumerGroup
	producer sarama.SyncProducer
	repo     *paymentpostgres.PaymentRepository
}

type inventoryHandler struct {
	producer sarama.SyncProducer
	repo     *paymentpostgres.PaymentRepository
}

func NewConsumer(broker string, repo *paymentpostgres.PaymentRepository) (*Consumer, error) {
	group, err := client.NewConsumerGroup([]string{broker}, groupID)
	if err != nil {
		return nil, err
	}

	producer, err := client.NewSyncProducer([]string{broker})
	if err != nil {
		_ = group.Close()
		return nil, err
	}

	return &Consumer{group: group, producer: producer, repo: repo}, nil
}

func (c *Consumer) Consume(ctx context.Context) error {
	handler := &inventoryHandler{producer: c.producer, repo: c.repo}

	for {
		if err := c.group.Consume(ctx, []string{topics.Inventory}, handler); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (h *inventoryHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *inventoryHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *inventoryHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		var in events.InventoryReservedEvent
		if err := json.Unmarshal(msg.Value, &in); err != nil {
			log.Printf("payment: failed to decode inventory event: %v", err)
			sess.MarkMessage(msg, "")
			continue
		}

		processed, err := h.repo.IsProcessed(context.Background(), in.EventID)
		if err != nil {
			log.Printf("payment: failed to check processed event %s: %v", in.EventID, err)
			sess.MarkMessage(msg, "")
			continue
		}

		if processed {
			log.Printf("payment: skipping already processed event %s", in.EventID)
			sess.MarkMessage(msg, "")
			continue
		}

		status := "success"
		if rand.Intn(100) < 10 {
			status = "failed"
		}

		out := events.PaymentProcessedEvent{
			EventID:   uuid.NewString(),
			OrderID:   in.OrderID,
			UserID:    in.UserID,
			Amount:    in.Total,
			Status:    status,
			Timestamp: time.Now(),
		}

		if err := h.repo.SavePayment(context.Background(), out); err != nil {
			log.Printf("payment: failed to persist payment event: %v", err)
		}

		if err := client.PublishJSON(h.producer, topics.Payments, in.OrderID, out); err != nil {
			log.Printf("payment: failed to publish payment event: %v", err)
		} else {
			log.Printf("payment: payment %s for order %s", status, in.OrderID)
		}

		if status == "failed" {
			failed := events.PaymentFailedEvent{
				EventID:   uuid.NewString(),
				OrderID:   in.OrderID,
				UserID:    in.UserID,
				Amount:    in.Total,
				Reason:    "card declined",
				Timestamp: time.Now(),
			}
			if err := client.PublishJSON(h.producer, topics.Notifications, in.OrderID, failed); err != nil {
				log.Printf("payment: failed to publish payment failure notification: %v", err)
			}
		}

		if err := h.repo.MarkProcessed(context.Background(), in.EventID, groupID); err != nil {
			log.Printf("payment: failed to mark processed event %s: %v", in.EventID, err)
		}

		sess.MarkMessage(msg, "")
	}
	return nil
}

func (c *Consumer) Close() error {
	if err := c.group.Close(); err != nil {
		return err
	}
	return c.producer.Close()
}
