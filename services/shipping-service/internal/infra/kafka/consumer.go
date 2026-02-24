package kafka

import (
	"context"
	"log"
	"time"

	"github.com/Shopify/sarama"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/client"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/topics"
	shippingapp "github.com/kareemhamed001/ecommerce-event-driven/services/shipping-service/internal/application/shipping"
)

const groupID = "shipping-service-group"

const (
	maxRetries     = 5
	initialBackoff = 250 * time.Millisecond
)

type Consumer struct {
	group    sarama.ConsumerGroup
	producer sarama.SyncProducer
	app      *shippingapp.Service
}

type paymentHandler struct {
	producer sarama.SyncProducer
	app      *shippingapp.Service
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

func NewConsumer(broker string, app *shippingapp.Service) (*Consumer, error) {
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
	handler := &paymentHandler{producer: c.producer, app: c.app}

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
		message, err := events.UnmarshalMessage[events.PaymentProcessedEvent](msg.Value)
		if err != nil {
			log.Printf("shipping: failed to decode payment event: %v", err)
			h.publishDLQ(context.Background(), msg, "", err, maxRetries)
			sess.MarkMessage(msg, "")
			continue
		}
		payment := message.Payload

		processed, err := h.app.IsProcessed(context.Background(), payment.EventID, groupID)
		if err != nil {
			log.Printf("shipping: failed to check processed event %s: %v", payment.EventID, err)
			h.publishDLQ(context.Background(), msg, payment.EventID, err, 0)
			sess.MarkMessage(msg, "")
			continue
		}
		if processed {
			sess.MarkMessage(msg, "")
			continue
		}

		var result shippingapp.ProcessResult
		err = withRetry(context.Background(), maxRetries, initialBackoff, func() error {
			var processErr error
			result, processErr = h.app.ProcessPayment(context.Background(), payment)
			if processErr != nil {
				return processErr
			}

			if result.Skip {
				return nil
			}

			if publishErr := client.PublishJSON(h.producer, topics.Shipping, payment.OrderID, result.Requested); publishErr != nil {
				return publishErr
			}

			if publishErr := client.PublishJSON(h.producer, topics.Shipping, payment.OrderID, result.Completed); publishErr != nil {
				return publishErr
			}

			if publishErr := client.PublishJSON(h.producer, topics.Notifications, payment.OrderID, result.Notification); publishErr != nil {
				return publishErr
			}

			return nil
		})
		if err != nil {
			log.Printf("shipping: failed after retries for event %s: %v", payment.EventID, err)
			h.publishDLQ(context.Background(), msg, payment.EventID, err, maxRetries)
			sess.MarkMessage(msg, "")
			continue
		}

		if result.Skip {
			log.Printf("shipping: skipped order %s due to payment status %s", payment.OrderID, payment.Status)
		} else {
			log.Printf("shipping: order %s shipped", payment.OrderID)
		}

		if err := h.app.MarkProcessed(context.Background(), payment.EventID, groupID); err != nil {
			log.Printf("shipping: failed to mark processed event %s: %v", payment.EventID, err)
		}

		sess.MarkMessage(msg, "")
	}

	return nil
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

func (h *paymentHandler) publishDLQ(ctx context.Context, msg *sarama.ConsumerMessage, sourceEventID string, cause error, retries int) {
	dlq := dlqMessage{
		SourceTopic:   msg.Topic,
		SourceKey:     string(msg.Key),
		SourceEventID: sourceEventID,
		Payload:       string(msg.Value),
		Error:         cause.Error(),
		Retries:       retries,
		FailedAt:      time.Now().UTC(),
	}

	if err := client.PublishJSON(h.producer, topics.ShippingDLQ, string(msg.Key), dlq); err != nil {
		log.Printf("shipping: failed to publish DLQ message: %v", err)
	}
}

func (c *Consumer) Close() error {
	if err := c.group.Close(); err != nil {
		return err
	}
	return c.producer.Close()
}
