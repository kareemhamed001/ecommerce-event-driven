package notification

import (
	"errors"
	"strings"
)

var ErrTopicRequired = errors.New("topic is required")

type Message struct {
	Topic   string
	Key     string
	Payload string
}

func NewMessage(topic, key, payload string) (Message, error) {
	if strings.TrimSpace(topic) == "" {
		return Message{}, ErrTopicRequired
	}

	return Message{
		Topic:   topic,
		Key:     key,
		Payload: payload,
	}, nil
}
