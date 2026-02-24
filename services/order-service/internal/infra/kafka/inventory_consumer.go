package kafka

import (
	"context"
	"log"

	"github.com/Shopify/sarama"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	orderapp "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/application/order"
)

const inventoryGroupID = "order-service-inventory-group"

type InventoryConsumer struct {
	group sarama.ConsumerGroup
	app   *orderapp.Service
}

type inventoryMessage struct {
	Type    string `json:"type"`
	OrderID string `json:"order_id"`
}

type inventoryOutcomeHandler struct {
	app *orderapp.Service
}

func NewInventoryConsumer(broker string, app *orderapp.Service) (*InventoryConsumer, error) {
	group, err := client.NewConsumerGroup([]string{broker}, inventoryGroupID)
	if err != nil {
		return nil, err
	}

	return &InventoryConsumer{group: group, app: app}, nil
}

func (c *InventoryConsumer) Consume(ctx context.Context) error {
	handler := &inventoryOutcomeHandler{app: c.app}

	for {
		if err := c.group.Consume(ctx, []string{topics.Inventory}, handler); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (h *inventoryOutcomeHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *inventoryOutcomeHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *inventoryOutcomeHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		message, err := events.UnmarshalMessage[inventoryMessage](msg.Value)
		if err != nil {
			log.Printf("order: failed to decode inventory event: %v", err)
			sess.MarkMessage(msg, "")
			continue
		}
		meta := message.Payload

		if err := h.app.HandleInventoryOutcome(context.Background(), meta.Type, meta.OrderID); err != nil {
			log.Printf("order: failed to handle inventory outcome type=%s order=%s: %v", meta.Type, meta.OrderID, err)
		}

		sess.MarkMessage(msg, "")
	}

	return nil
}

func (c *InventoryConsumer) Close() error {
	return c.group.Close()
}
