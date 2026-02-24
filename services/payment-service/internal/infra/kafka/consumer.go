package kafka

import (
	"context"
	"log"

	"github.com/Shopify/sarama"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	paymentapp "github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/application/payment"
)

const groupID = "payment-service-group"

type Consumer struct {
	group    sarama.ConsumerGroup
	producer sarama.SyncProducer
	app      *paymentapp.Service
}

type inventoryHandler struct {
	producer sarama.SyncProducer
	app      *paymentapp.Service
}

func NewConsumer(broker string, app *paymentapp.Service) (*Consumer, error) {
	group, err := client.NewConsumerGroup([]string{broker}, groupID)
	if err != nil {
		return nil, err
	}

	producer, err := client.NewSyncProducer([]string{broker})
	if err != nil {
		_ = group.Close()
		return nil, err
	}

	return &Consumer{group: group, producer: producer, app: app}, nil
}

func (c *Consumer) Consume(ctx context.Context) error {
	handler := &inventoryHandler{producer: c.producer, app: c.app}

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
		message, err := events.UnmarshalMessage[events.InventoryReservedEvent](msg.Value)
		if err != nil {
			log.Printf("payment: failed to decode inventory event: %v", err)
			sess.MarkMessage(msg, "")
			continue
		}
		in := message.Payload

		result, err := h.app.ProcessInventoryReserved(context.Background(), in)
		if err != nil {
			log.Printf("payment: failed to process inventory event %s: %v", in.EventID, err)
			sess.MarkMessage(msg, "")
			continue
		}

		if result.Skip {
			log.Printf("payment: skipping already processed event %s", in.EventID)
			sess.MarkMessage(msg, "")
			continue
		}

		if err := client.PublishJSON(h.producer, topics.Payments, in.OrderID, result.Payment); err != nil {
			log.Printf("payment: failed to publish payment event: %v", err)
		} else {
			log.Printf("payment: payment %s for order %s", result.Payment.Status, in.OrderID)
		}

		if result.FailureNotice != nil {
			if err := client.PublishJSON(h.producer, topics.Notifications, in.OrderID, result.FailureNotice); err != nil {
				log.Printf("payment: failed to publish payment failure notification: %v", err)
			}
		}

		if err := h.app.MarkProcessed(context.Background(), in.EventID, groupID); err != nil {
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
