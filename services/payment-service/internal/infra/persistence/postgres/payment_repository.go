package postgres

import (
	"context"
	"time"

	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type PaymentRepository struct {
	db *gorm.DB
}

type paymentModel struct {
	PaymentEventID string    `gorm:"column:payment_event_id;primaryKey"`
	OrderID        string    `gorm:"column:order_id;not null"`
	UserID         string    `gorm:"column:user_id;not null"`
	Amount         float64   `gorm:"column:amount;type:numeric(12,2);not null"`
	Status         string    `gorm:"column:status;not null"`
	CreatedAt      time.Time `gorm:"column:created_at;not null"`
}

func (paymentModel) TableName() string {
	return "payments"
}

type processedEventModel struct {
	EventID       string    `gorm:"column:event_id;primaryKey"`
	ConsumerGroup string    `gorm:"column:consumer_group;not null"`
	ProcessedAt   time.Time `gorm:"column:processed_at;not null"`
}

func (processedEventModel) TableName() string {
	return "processed_events"
}

func NewPaymentRepository(dsn string) (*PaymentRepository, error) {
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

	repo := &PaymentRepository{db: db}
	if err := repo.initSchema(); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	return repo, nil
}

func (r *PaymentRepository) initSchema() error {
	return r.db.AutoMigrate(&paymentModel{}, &processedEventModel{})
}

func (r *PaymentRepository) SavePayment(ctx context.Context, event events.PaymentProcessedEvent) error {
	model := paymentModel{
		PaymentEventID: event.EventID,
		OrderID:        event.OrderID,
		UserID:         event.UserID,
		Amount:         event.Amount,
		Status:         string(event.Status),
		CreatedAt:      time.Now().UTC(),
	}

	return r.db.WithContext(ctx).
		Clauses(clause.OnConflict{DoNothing: true}).
		Create(&model).Error
}

func (r *PaymentRepository) IsProcessed(ctx context.Context, eventID string) (bool, error) {
	var count int64
	if err := r.db.WithContext(ctx).Model(&processedEventModel{}).Where("event_id = ?", eventID).Count(&count).Error; err != nil {
		return false, err
	}

	return count > 0, nil
}

func (r *PaymentRepository) MarkProcessed(ctx context.Context, eventID, consumerGroup string) error {
	model := processedEventModel{
		EventID:       eventID,
		ConsumerGroup: consumerGroup,
		ProcessedAt:   time.Now().UTC(),
	}

	return r.db.WithContext(ctx).
		Clauses(clause.OnConflict{DoNothing: true}).
		Create(&model).Error
}

func (r *PaymentRepository) Close() error {
	sqlDB, err := r.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}
