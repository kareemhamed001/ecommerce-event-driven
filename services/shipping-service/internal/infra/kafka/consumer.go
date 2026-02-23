package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/Shopify/sarama"
	"github.com/google/uuid"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	shippingmongo "github.com/kareemhamed001/ecommerce-event-driven/services/shipping-service/internal/infra/persistence/mongo"
)

const groupID = "shipping-service-group"

type Consumer struct {
	group    sarama.ConsumerGroup
	producer sarama.SyncProducer
	repo     *shippingmongo.ShipmentRepository
}

type paymentHandler struct {
	producer sarama.SyncProducer
	repo     *shippingmongo.ShipmentRepository
}

func NewConsumer(broker string, repo *shippingmongo.ShipmentRepository) (*Consumer, error) {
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
	handler := &paymentHandler{producer: c.producer, repo: c.repo}

	for {
		if err := c.group.Consume(ctx, []string{topics.Payments}, handler); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (h *paymentHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *paymentHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *paymentHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		var payment events.PaymentProcessedEvent
		if err := json.Unmarshal(msg.Value, &payment); err != nil {
			log.Printf("shipping: failed to decode payment event: %v", err)
			sess.MarkMessage(msg, "")
			continue
		}

		if payment.Status != "success" {
			log.Printf("shipping: skipped order %s due to payment status %s", payment.OrderID, payment.Status)
			sess.MarkMessage(msg, "")
			continue
		}

		shippingRequested := events.ShippingRequestedEvent{
			EventID:   uuid.NewString(),
			OrderID:   payment.OrderID,
			UserID:    payment.UserID,
			Address:   "Default customer address",
			Items:     nil,
			Timestamp: time.Now(),
		}
		if err := h.repo.SaveRequested(context.Background(), shippingRequested); err != nil {
			log.Printf("shipping: failed to persist requested shipment: %v", err)
		}
		_ = client.PublishJSON(h.producer, topics.Shipping, payment.OrderID, shippingRequested)

		shippingCompleted := events.ShippingCompletedEvent{
			EventID:    uuid.NewString(),
			OrderID:    payment.OrderID,
			TrackingID: "TRK-" + payment.OrderID,
			Timestamp:  time.Now(),
		}
		if err := h.repo.SaveCompleted(context.Background(), shippingCompleted); err != nil {
			log.Printf("shipping: failed to persist completed shipment: %v", err)
		}

		if err := client.PublishJSON(h.producer, topics.Shipping, payment.OrderID, shippingCompleted); err != nil {
			log.Printf("shipping: failed to publish completion event: %v", err)
		} else {
			log.Printf("shipping: order %s shipped", payment.OrderID)
		}

		notif := map[string]any{
			"event_id":    uuid.NewString(),
			"order_id":    payment.OrderID,
			"user_id":     payment.UserID,
			"status":      "shipped",
			"tracking_id": "TRK-" + payment.OrderID,
			"timestamp":   time.Now(),
		}
		_ = client.PublishJSON(h.producer, topics.Notifications, payment.OrderID, notif)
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
