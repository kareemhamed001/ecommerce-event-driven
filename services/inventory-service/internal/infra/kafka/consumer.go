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
	redisstore "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/infra/persistence/redis"
)

const (
	inventorySourceTopic = topics.Orders
	inventoryGroupID     = "inventory-service-group"
)

type Consumer struct {
	group    sarama.ConsumerGroup
	producer sarama.SyncProducer
	store    *redisstore.Store
}

func NewConsumer(broker string, store *redisstore.Store) (*Consumer, error) {
	group, err := client.NewConsumerGroup([]string{broker}, inventoryGroupID)
	if err != nil {
		return nil, err
	}

	producer, err := client.NewSyncProducer([]string{broker})
	if err != nil {
		_ = group.Close()
		return nil, err
	}

	return &Consumer{group: group, producer: producer, store: store}, nil
}

func (c *Consumer) ConsumeOrders(ctx context.Context) error {
	handler := newOrderHandler(c.producer, c.store)

	log.Println("Inventory service consuming orders...")

	for {
		if err := c.group.Consume(ctx, []string{inventorySourceTopic}, handler); err != nil {
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		handler = newOrderHandler(c.producer, c.store)
	}
}

// OrderHandler implements sarama.ConsumerGroupHandler.
type OrderHandler struct {
	ready    chan struct{}
	producer sarama.SyncProducer
	store    *redisstore.Store
}

func newOrderHandler(producer sarama.SyncProducer, store *redisstore.Store) *OrderHandler {
	return &OrderHandler{ready: make(chan struct{}), producer: producer, store: store}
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
		var event events.OrderCreatedEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("Failed to unmarshal event: %v", err)
			sess.MarkMessage(msg, "")
			continue
		}

		log.Printf("Received OrderCreated: %s", event.OrderID)

		processed, err := h.store.IsEventProcessed(context.Background(), event.EventID)
		if err != nil {
			log.Printf("Failed to check processed status for event %s: %v", event.EventID, err)
			sess.MarkMessage(msg, "")
			continue
		}

		if processed {
			log.Printf("Skipping already processed event %s", event.EventID)
			sess.MarkMessage(msg, "")
			continue
		}

		if err := h.handleOrderCreated(event); err != nil {
			log.Printf("Failed to reserve inventory for order %s: %v", event.OrderID, err)
			sess.MarkMessage(msg, "")
			continue
		}

		if err := h.store.MarkEventProcessed(context.Background(), event.EventID); err != nil {
			log.Printf("Failed to mark event as processed %s: %v", event.EventID, err)
		}

		sess.MarkMessage(msg, "")
	}

	return nil
}

func (h *OrderHandler) handleOrderCreated(event events.OrderCreatedEvent) error {
	ok, err := h.store.Reserve(context.Background(), event.OrderID, event.Items)
	if err != nil {
		return err
	}

	if !ok {
		log.Printf("Insufficient stock for order %s", event.OrderID)
		return nil
	}

	reserved := events.InventoryReservedEvent{
		EventID:   uuid.NewString(),
		OrderID:   event.OrderID,
		UserID:    event.UserID,
		Items:     event.Items,
		Total:     event.Total,
		Timestamp: time.Now(),
	}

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
