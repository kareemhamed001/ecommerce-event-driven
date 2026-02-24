package kafka

import (
	"context"
	"log"

	"github.com/Shopify/sarama"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	inventoryapp "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/application/inventory"
)

const (
	inventorySourceTopic = topics.Orders
	inventoryGroupID     = "inventory-service-group"
)

type Consumer struct {
	group    sarama.ConsumerGroup
	producer sarama.SyncProducer
	app      *inventoryapp.Service
}

func NewConsumer(broker string, app *inventoryapp.Service) (*Consumer, error) {
	group, err := client.NewConsumerGroup([]string{broker}, inventoryGroupID)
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

func (c *Consumer) ConsumeOrders(ctx context.Context) error {
	handler := newOrderHandler(c.producer, c.app)

	log.Println("Inventory service consuming orders...")

	for {
		if err := c.group.Consume(ctx, []string{inventorySourceTopic}, handler); err != nil {
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		handler = newOrderHandler(c.producer, c.app)
	}
}

// OrderHandler implements sarama.ConsumerGroupHandler.
type OrderHandler struct {
	ready    chan struct{}
	producer sarama.SyncProducer
	app      *inventoryapp.Service
}

func newOrderHandler(producer sarama.SyncProducer, app *inventoryapp.Service) *OrderHandler {
	return &OrderHandler{ready: make(chan struct{}), producer: producer, app: app}
}

func (h *OrderHandler) Setup(sarama.ConsumerGroupSession) error {
	close(h.ready)
	return nil
}

func (h *OrderHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *OrderHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		message, err := events.UnmarshalMessage[events.OrderCreatedEvent](msg.Value)
		if err != nil {
			log.Printf("Failed to unmarshal event: %v", err)
			sess.MarkMessage(msg, "")
			continue
		}
		event := message.Payload

		log.Printf("Received OrderCreated: %s", event.OrderID)

		if err := h.handleOrderCreated(event); err != nil {
			log.Printf("Failed to reserve inventory for order %s: %v", event.OrderID, err)
			sess.MarkMessage(msg, "")
			continue
		}

		sess.MarkMessage(msg, "")
	}

	return nil
}

func (h *OrderHandler) handleOrderCreated(event events.OrderCreatedEvent) error {
	outcome, err := h.app.ProcessOrderCreated(context.Background(), event)
	if err != nil {
		return err
	}
	if outcome.Skip {
		log.Printf("Skipping already processed event %s", event.EventID)
		return nil
	}

	if !outcome.Reserved {
		log.Printf("Insufficient stock for order %s", event.OrderID)
		rejected := inventoryapp.BuildRejectedEvent(event, outcome.Reason)

		if err := client.PublishJSON(h.producer, topics.Inventory, event.OrderID, rejected); err != nil {
			return err
		}

		return nil
	}

	reserved := inventoryapp.BuildReservedEvent(event)

	if err := client.PublishJSON(h.producer, topics.Inventory, event.OrderID, reserved); err != nil {
		return err
	}

	log.Printf("Inventory reserved and published for order %s", event.OrderID)
	return nil
}

func (c *Consumer) Close() error {
	if err := c.group.Close(); err != nil {
		return err
	}

	return c.producer.Close()
}
