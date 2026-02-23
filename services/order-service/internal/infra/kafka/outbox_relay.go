package kafka

import (
	"context"
	"log"
	"time"

	orderpostgres "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/infra/persistence/postgres"
)

type OutboxRelay struct {
	repo     *orderpostgres.OrderRepository
	producer *Producer
	interval time.Duration
	batch    int
}

func NewOutboxRelay(repo *orderpostgres.OrderRepository, producer *Producer, interval time.Duration, batch int) *OutboxRelay {
	if batch <= 0 {
		batch = 50
	}

	return &OutboxRelay{
		repo:     repo,
		producer: producer,
		interval: interval,
		batch:    batch,
	}
}

func (r *OutboxRelay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.flush(ctx)
		}
	}
}

func (r *OutboxRelay) flush(ctx context.Context) {
	messages, err := r.repo.FetchPendingOutbox(ctx, r.batch)
	if err != nil {
		log.Printf("outbox: failed to fetch pending messages: %v", err)
		return
	}

	if len(messages) == 0 {
		return
	}

	published := make([]int64, 0, len(messages))
	for _, message := range messages {
		if err := r.producer.PublishMessage(message.Topic, message.Key, message.Payload); err != nil {
			log.Printf("outbox: publish failed for id=%d: %v", message.ID, err)
			continue
		}
		published = append(published, message.ID)
	}

	if err := r.repo.MarkOutboxPublished(ctx, published); err != nil {
		log.Printf("outbox: failed to mark published events: %v", err)
	}
}
