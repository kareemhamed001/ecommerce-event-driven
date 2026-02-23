package kafka

import (
	"time"

	"github.com/Shopify/sarama"
	"github.com/google/uuid"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
)

type Producer struct {
	producer sarama.SyncProducer
}

func NewProducer(broker string) (*Producer, error) {
	producer, err := client.NewSyncProducer([]string{broker})
	if err != nil {
		return nil, err
	}

	return &Producer{producer: producer}, nil
}

func (p *Producer) PublishOrderCreated(orderID, userID string, items []events.OrderItem, total float64) error {
	event := events.OrderCreatedEvent{
		EventID:   uuid.New().String(),
		OrderID:   orderID,
		UserID:    userID,
		Items:     items,
		Total:     total,
		Timestamp: time.Now(),
	}

	return client.PublishJSON(p.producer, topics.Orders, orderID, event)
}

func (p *Producer) PublishMessage(topic, key string, payload []byte) error {
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(payload),
	}

	_, _, err := p.producer.SendMessage(msg)
	return err
}

func (p *Producer) Close() error {
	return p.producer.Close()
}
