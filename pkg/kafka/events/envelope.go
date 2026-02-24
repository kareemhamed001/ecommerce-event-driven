package events

import (
	"encoding/json"
	"errors"
	"time"
)

var ErrInvalidEnvelope = errors.New("invalid envelope payload")

type EventEnvelope struct {
	EventID       string    `json:"event_id"`
	EventType     string    `json:"event_type"`
	EventVersion  string    `json:"event_version"`
	OccurredAt    time.Time `json:"occurred_at"`
	Producer      string    `json:"producer"`
	CorrelationID string    `json:"correlation_id"`
	CausationID   string    `json:"causation_id"`
}

type Message[T any] struct {
	Envelope EventEnvelope `json:"envelope"`
	Payload  T             `json:"payload"`
}

func UnmarshalMessage[T any](data []byte) (Message[T], error) {
	var probe struct {
		Envelope json.RawMessage `json:"envelope"`
		Payload  json.RawMessage `json:"payload"`
	}

	if err := json.Unmarshal(data, &probe); err == nil && len(probe.Envelope) > 0 && len(probe.Payload) > 0 {
		var message Message[T]
		if err := json.Unmarshal(data, &message); err != nil {
			return Message[T]{}, err
		}
		return message, nil
	}

	var payload T
	if err := json.Unmarshal(data, &payload); err != nil {
		return Message[T]{}, ErrInvalidEnvelope
	}

	return Message[T]{Payload: payload}, nil
}
