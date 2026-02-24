package client

import (
	"encoding/json"
	"reflect"
	"time"

	"github.com/Shopify/sarama"
	"github.com/google/uuid"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
)

// NewSyncProducer creates and returns a new Sarama synchronous producer with optimized configuration.
// The producer is configured for reliability and consistency in message delivery.
//
// Parameters:
//   - brokers: A slice of Kafka broker addresses (e.g., ["localhost:9092"])
//
// Returns:
//   - sarama.SyncProducer: A synchronous producer that blocks until the message is written
//   - error: An error if producer creation fails
//
// Configuration details:
//   - Version (V3_3_1_0): Specifies Kafka protocol version 3.3.1.0 for compatibility with the broker
//   - RequiredAcks (WaitForAll): Ensures the message is acknowledged by all in-sync replicas before returning,
//     providing strong durability guarantees and preventing data loss
//   - Retry.Max (5): Automatically retries failed message sends up to 5 times to handle transient failures
//   - Return.Successes (true): Enables the producer to return success confirmations, allowing the caller
//     to verify that each message was successfully written to Kafka
//
// The name and error can be wrapped in a custom error for better error handling and debugging.
func NewSyncProducer(brokers []string) (sarama.SyncProducer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_3_1_0
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5
	config.Producer.Return.Successes = true

	return sarama.NewSyncProducer(brokers, config)
}

func NewConsumerGroup(brokers []string, groupID string) (sarama.ConsumerGroup, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V3_3_1_0
	config.Consumer.Return.Errors = true
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	return sarama.NewConsumerGroup(brokers, groupID, config)
}

func PublishJSON(producer sarama.SyncProducer, topic string, key string, payload any) error {
	wrapped := events.Message[any]{
		Envelope: events.EventEnvelope{
			EventID:       resolveEventID(payload),
			EventType:     resolveEventType(payload),
			EventVersion:  "v1",
			OccurredAt:    time.Now().UTC(),
			Producer:      "unknown",
			CorrelationID: key,
			CausationID:   "",
		},
		Payload: payload,
	}

	data, err := json.Marshal(wrapped)
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(data),
	}

	_, _, err = producer.SendMessage(msg)
	return err
}

func resolveEventType(payload any) string {
	t := reflect.TypeOf(payload)
	if t == nil {
		return "unknown"
	}
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t.Name()
}

func resolveEventID(payload any) string {
	v := reflect.ValueOf(payload)
	if !v.IsValid() {
		return uuid.NewString()
	}

	if v.Kind() == reflect.Ptr {
		if v.IsNil() {
			return uuid.NewString()
		}
		v = v.Elem()
	}

	if v.Kind() == reflect.Struct {
		field := v.FieldByName("EventID")
		if field.IsValid() && field.Kind() == reflect.String {
			eventID := field.String()
			if eventID != "" {
				return eventID
			}
		}
	}

	return uuid.NewString()
}
