package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lib/pq"
)

var ErrInvalidOutboxPayload = errors.New("invalid outbox payload")

type OutboxMessage struct {
	ID      int64
	Topic   string
	Key     string
	Payload []byte
}

type OrderRepository struct {
	db *sql.DB
}

func NewOrderRepository(dsn string) (*OrderRepository, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}

	repo := &OrderRepository{db: db}
	if err := repo.initSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}

	return repo, nil
}

func (r *OrderRepository) initSchema() error {
	const query = `
	CREATE TABLE IF NOT EXISTS orders (
		order_id TEXT PRIMARY KEY,
		user_id TEXT NOT NULL,
		total NUMERIC(12,2) NOT NULL,
		status TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL
	);

	CREATE TABLE IF NOT EXISTS outbox_events (
		id BIGSERIAL PRIMARY KEY,
		event_id TEXT NOT NULL UNIQUE,
		aggregate_id TEXT NOT NULL,
		topic TEXT NOT NULL,
		message_key TEXT NOT NULL,
		payload JSONB NOT NULL,
		published BOOLEAN NOT NULL DEFAULT FALSE,
		published_at TIMESTAMPTZ NULL,
		created_at TIMESTAMPTZ NOT NULL
	);`
	_, err := r.db.Exec(query)
	return err
}

func (r *OrderRepository) SaveOrder(ctx context.Context, orderID, userID string, total float64, status string) error {
	const query = `
	INSERT INTO orders (order_id, user_id, total, status, created_at)
	VALUES ($1, $2, $3, $4, $5)
	ON CONFLICT (order_id) DO NOTHING;`

	_, err := r.db.ExecContext(ctx, query, orderID, userID, total, status, time.Now().UTC())
	return err
}

func (r *OrderRepository) SaveOrderWithOutbox(ctx context.Context, orderID, userID string, total float64, status string, eventID, topic, key string, payload []byte) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	const orderQuery = `
	INSERT INTO orders (order_id, user_id, total, status, created_at)
	VALUES ($1, $2, $3, $4, $5)
	ON CONFLICT (order_id) DO NOTHING;`

	if _, err = tx.ExecContext(ctx, orderQuery, orderID, userID, total, status, time.Now().UTC()); err != nil {
		return err
	}

	const outboxQuery = `
	INSERT INTO outbox_events (event_id, aggregate_id, topic, message_key, payload, published, created_at)
	VALUES ($1, $2, $3, $4, $5::jsonb, FALSE, $6)
	ON CONFLICT (event_id) DO NOTHING;`

	if !json.Valid(payload) {
		return ErrInvalidOutboxPayload
	}

	if _, err = tx.ExecContext(ctx, outboxQuery, eventID, orderID, topic, key, string(payload), time.Now().UTC()); err != nil {
		return err
	}

	err = tx.Commit()
	return err
}

func (r *OrderRepository) FetchPendingOutbox(ctx context.Context, limit int) ([]OutboxMessage, error) {
	const query = `
	SELECT id, topic, message_key, payload::text
	FROM outbox_events
	WHERE published = FALSE
	ORDER BY id ASC
	LIMIT $1;`

	rows, err := r.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	messages := make([]OutboxMessage, 0)
	for rows.Next() {
		var message OutboxMessage
		var payloadText string
		if err := rows.Scan(&message.ID, &message.Topic, &message.Key, &payloadText); err != nil {
			return nil, err
		}
		message.Payload = []byte(payloadText)
		messages = append(messages, message)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return messages, nil
}

func (r *OrderRepository) MarkOutboxPublished(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}

	const query = `
	UPDATE outbox_events
	SET published = TRUE, published_at = $1
	WHERE id = ANY($2);`

	_, err := r.db.ExecContext(ctx, query, time.Now().UTC(), pq.Array(ids))
	return err
}

func (r *OrderRepository) Close() error {
	return r.db.Close()
}
