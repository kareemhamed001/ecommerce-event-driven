package kafka

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"time"

	"github.com/Shopify/sarama"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	notificationapp "github.com/kareemhamed001/ecommerce-event-driven/services/notification-service/internal/application/notification"
)

const groupID = "notification-service-group"

const (
	maxRetries     = 5
	initialBackoff = 250 * time.Millisecond
)

type Consumer struct {
	group    sarama.ConsumerGroup
	producer sarama.SyncProducer
	app      *notificationapp.Service
}

type notificationHandler struct {
	producer sarama.SyncProducer
	app      *notificationapp.Service
}

type dlqMessage struct {
	SourceTopic   string    `json:"source_topic"`
	SourceKey     string    `json:"source_key"`
	SourceEventID string    `json:"source_event_id"`
	Payload       string    `json:"payload"`
	Error         string    `json:"error"`
	Retries       int       `json:"retries"`
	FailedAt      time.Time `json:"failed_at"`
}

func NewConsumer(broker string, app *notificationapp.Service) (*Consumer, error) {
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
	handler := &notificationHandler{producer: c.producer, app: c.app}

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

		eventID := extractEventID(msg.Topic, msg.Key, msg.Value)

		err := withRetry(context.Background(), maxRetries, initialBackoff, func() error {
			return h.app.ProcessMessage(context.Background(), eventID, groupID, msg.Topic, string(msg.Key), msg.Value)
		})
		if err != nil {
			log.Printf("notification: failed to persist message after retries: %v", err)
			h.publishDLQ(context.Background(), msg, eventID, err, maxRetries)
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

func withRetry(ctx context.Context, attempts int, initialDelay time.Duration, fn func() error) error {
	if attempts <= 0 {
		attempts = 1
	}

	delay := initialDelay
	var err error
	for try := 1; try <= attempts; try++ {
		err = fn()
		if err == nil {
			return nil
		}

		if try == attempts {
			break
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}

		delay *= 2
	}

	return err
}

func extractEventID(topic string, key, payload []byte) string {
	var wrapped struct {
		Envelope struct {
			EventID string `json:"event_id"`
		} `json:"envelope"`
	}
	if err := json.Unmarshal(payload, &wrapped); err == nil && wrapped.Envelope.EventID != "" {
		return wrapped.Envelope.EventID
	}

	var probe struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(payload, &probe); err == nil && probe.EventID != "" {
		return probe.EventID
	}

	hash := sha256.Sum256(append(append([]byte(topic+":"), key...), payload...))
	return "fallback:" + hex.EncodeToString(hash[:])
}

func (h *notificationHandler) publishDLQ(ctx context.Context, msg *sarama.ConsumerMessage, sourceEventID string, cause error, retries int) {
	dlq := dlqMessage{
		SourceTopic:   msg.Topic,
		SourceKey:     string(msg.Key),
		SourceEventID: sourceEventID,
		Payload:       string(msg.Value),
		Error:         cause.Error(),
		Retries:       retries,
		FailedAt:      time.Now().UTC(),
	}

	if err := client.PublishJSON(h.producer, topics.NotifyDLQ, string(msg.Key), dlq); err != nil {
		log.Printf("notification: failed to publish DLQ message: %v", err)
	}
}
