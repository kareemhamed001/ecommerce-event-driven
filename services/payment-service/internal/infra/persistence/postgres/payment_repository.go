package postgres

import (
	"context"
	"database/sql"
	"time"

	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	_ "github.com/lib/pq"
)

type PaymentRepository struct {
	db *sql.DB
}

func NewPaymentRepository(dsn string) (*PaymentRepository, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}

	repo := &PaymentRepository{db: db}
	if err := repo.initSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}

	return repo, nil
}

func (r *PaymentRepository) initSchema() error {
	const query = `
	CREATE TABLE IF NOT EXISTS payments (
		payment_event_id TEXT PRIMARY KEY,
		order_id TEXT NOT NULL,
		user_id TEXT NOT NULL,
		amount NUMERIC(12,2) NOT NULL,
		status TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL
	);

	CREATE TABLE IF NOT EXISTS processed_events (
		event_id TEXT PRIMARY KEY,
		consumer_group TEXT NOT NULL,
		processed_at TIMESTAMPTZ NOT NULL
	);`
	_, err := r.db.Exec(query)
	return err
}

func (r *PaymentRepository) SavePayment(ctx context.Context, event events.PaymentProcessedEvent) error {
	const query = `
	INSERT INTO payments (payment_event_id, order_id, user_id, amount, status, created_at)
	VALUES ($1, $2, $3, $4, $5, $6)
	ON CONFLICT (payment_event_id) DO NOTHING;`

	_, err := r.db.ExecContext(ctx, query, event.EventID, event.OrderID, event.UserID, event.Amount, event.Status, time.Now().UTC())
	return err
}

func (r *PaymentRepository) IsProcessed(ctx context.Context, eventID string) (bool, error) {
	const query = `SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1);`

	var exists bool
	if err := r.db.QueryRowContext(ctx, query, eventID).Scan(&exists); err != nil {
		return false, err
	}

	return exists, nil
}

func (r *PaymentRepository) MarkProcessed(ctx context.Context, eventID, consumerGroup string) error {
	const query = `
	INSERT INTO processed_events (event_id, consumer_group, processed_at)
	VALUES ($1, $2, $3)
	ON CONFLICT (event_id) DO NOTHING;`

	_, err := r.db.ExecContext(ctx, query, eventID, consumerGroup, time.Now().UTC())
	return err
}

func (r *PaymentRepository) Close() error {
	return r.db.Close()
}
