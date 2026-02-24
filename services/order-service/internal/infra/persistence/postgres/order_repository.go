package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	orderdomain "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/domain/order"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrInvalidOutboxPayload = errors.New("invalid outbox payload")

type OutboxMessage struct {
	ID      int64
	Topic   string
	Key     string
	Payload []byte
}

type OrderRepository struct {
	db *gorm.DB
}

type orderModel struct {
	OrderID   string    `gorm:"column:order_id;primaryKey"`
	UserID    string    `gorm:"column:user_id;not null"`
	Total     float64   `gorm:"column:total;type:numeric(12,2);not null"`
	Status    string    `gorm:"column:status;not null"`
	CreatedAt time.Time `gorm:"column:created_at;not null"`
}

func (orderModel) TableName() string {
	return "orders"
}

type outboxEventModel struct {
	ID          int64      `gorm:"column:id;primaryKey;autoIncrement"`
	EventID     string     `gorm:"column:event_id;uniqueIndex;not null"`
	AggregateID string     `gorm:"column:aggregate_id;not null"`
	Topic       string     `gorm:"column:topic;not null"`
	MessageKey  string     `gorm:"column:message_key;not null"`
	Payload     []byte     `gorm:"column:payload;type:jsonb;not null"`
	Published   bool       `gorm:"column:published;not null;default:false"`
	PublishedAt *time.Time `gorm:"column:published_at"`
	CreatedAt   time.Time  `gorm:"column:created_at;not null"`
}

func (outboxEventModel) TableName() string {
	return "outbox_events"
}

func NewOrderRepository(dsn string) (*OrderRepository, error) {
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		return nil, err
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	if err := sqlDB.Ping(); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	repo := &OrderRepository{db: db}
	if err := repo.initSchema(); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	return repo, nil
}

func (r *OrderRepository) initSchema() error {
	return r.db.AutoMigrate(&orderModel{}, &outboxEventModel{})
}

func (r *OrderRepository) SaveOrder(ctx context.Context, orderID, userID string, total float64, status string) error {
	model := orderModel{
		OrderID:   orderID,
		UserID:    userID,
		Total:     total,
		Status:    status,
		CreatedAt: time.Now().UTC(),
	}

	return r.db.WithContext(ctx).
		Clauses(clause.OnConflict{DoNothing: true}).
		Create(&model).Error
}

func (r *OrderRepository) UpdateOrderStatus(ctx context.Context, orderID, status string) error {
	return r.db.WithContext(ctx).
		Model(&orderModel{}).
		Where("order_id = ?", orderID).
		Update("status", status).Error
}

func (r *OrderRepository) GetOrderByID(ctx context.Context, orderID string) (string, string, float64, string, time.Time, error) {
	var row orderModel
	err := r.db.WithContext(ctx).Where("order_id = ?", orderID).First(&row).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "", "", 0, "", time.Time{}, orderdomain.ErrOrderNotFound
		}
		return "", "", 0, "", time.Time{}, err
	}

	return row.OrderID, row.UserID, row.Total, row.Status, row.CreatedAt, nil
}

func (r *OrderRepository) SaveOrderWithOutbox(ctx context.Context, orderID, userID string, total float64, status string, eventID, topic, key string, payload []byte) error {
	if !json.Valid(payload) {
		return ErrInvalidOutboxPayload
	}

	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		order := orderModel{
			OrderID:   orderID,
			UserID:    userID,
			Total:     total,
			Status:    status,
			CreatedAt: time.Now().UTC(),
		}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&order).Error; err != nil {
			return err
		}

		outbox := outboxEventModel{
			EventID:     eventID,
			AggregateID: orderID,
			Topic:       topic,
			MessageKey:  key,
			Payload:     payload,
			Published:   false,
			CreatedAt:   time.Now().UTC(),
		}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&outbox).Error; err != nil {
			return err
		}

		return nil
	})
}

func (r *OrderRepository) FetchPendingOutbox(ctx context.Context, limit int) ([]OutboxMessage, error) {
	var rows []outboxEventModel
	err := r.db.WithContext(ctx).
		Where("published = ?", false).
		Order("id ASC").
		Limit(limit).
		Find(&rows).Error
	if err != nil {
		return nil, err
	}

	messages := make([]OutboxMessage, 0, len(rows))
	for _, row := range rows {
		messages = append(messages, OutboxMessage{
			ID:      row.ID,
			Topic:   row.Topic,
			Key:     row.MessageKey,
			Payload: row.Payload,
		})
	}

	return messages, nil
}

func (r *OrderRepository) MarkOutboxPublished(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}

	now := time.Now().UTC()
	return r.db.WithContext(ctx).
		Model(&outboxEventModel{}).
		Where("id IN ?", ids).
		Updates(map[string]any{"published": true, "published_at": now}).Error
}

func (r *OrderRepository) Close() error {
	sqlDB, err := r.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}
