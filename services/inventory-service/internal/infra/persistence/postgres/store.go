package postgres

import (
	"context"
	"errors"
	"time"

	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Product struct {
	ProductID string    `json:"product_id"`
	Name      string    `json:"name"`
	Stock     int       `json:"stock"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Store struct {
	db *gorm.DB
}

type productModel struct {
	ProductID string    `gorm:"column:product_id;primaryKey"`
	Name      string    `gorm:"column:name;not null"`
	Stock     int       `gorm:"column:stock;not null"`
	CreatedAt time.Time `gorm:"column:created_at;not null"`
	UpdatedAt time.Time `gorm:"column:updated_at;not null"`
}

func (productModel) TableName() string {
	return "products"
}

type reservationModel struct {
	OrderID   string    `gorm:"column:order_id;primaryKey"`
	Status    string    `gorm:"column:status;not null"`
	CreatedAt time.Time `gorm:"column:created_at;not null"`
}

func (reservationModel) TableName() string {
	return "reservations"
}

type processedEventModel struct {
	EventID     string    `gorm:"column:event_id;primaryKey"`
	ProcessedAt time.Time `gorm:"column:processed_at;not null"`
}

func (processedEventModel) TableName() string {
	return "processed_events"
}

func NewStore(dsn string) (*Store, error) {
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

	s := &Store{db: db}
	if err := s.initSchema(); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	return s, nil
}

func (s *Store) initSchema() error {
	return s.db.AutoMigrate(&productModel{}, &reservationModel{}, &processedEventModel{})
}

func (s *Store) Reserve(ctx context.Context, orderID string, items []events.OrderItem) (bool, error) {
	reserved := false
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, item := range items {
			var product productModel
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("product_id = ?", item.ProductID).First(&product).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					reserved = false
					return nil
				}
				return err
			}

			if product.Stock < item.Quantity {
				reserved = false
				return nil
			}
		}

		now := time.Now().UTC()
		for _, item := range items {
			if err := tx.Model(&productModel{}).
				Where("product_id = ?", item.ProductID).
				Updates(map[string]any{"stock": gorm.Expr("stock - ?", item.Quantity), "updated_at": now}).Error; err != nil {
				return err
			}
		}

		reservation := reservationModel{OrderID: orderID, Status: "reserved", CreatedAt: now}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&reservation).Error; err != nil {
			return err
		}

		reserved = true
		return nil
	})
	if err != nil {
		return false, err
	}

	return reserved, nil
}

func (s *Store) IsEventProcessed(ctx context.Context, eventID string) (bool, error) {
	var count int64
	err := s.db.WithContext(ctx).Model(&processedEventModel{}).Where("event_id = ?", eventID).Count(&count).Error
	if err != nil {
		return false, err
	}

	return count > 0, nil
}

func (s *Store) MarkEventProcessed(ctx context.Context, eventID string) error {
	model := processedEventModel{EventID: eventID, ProcessedAt: time.Now().UTC()}
	return s.db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&model).Error
}

func (s *Store) CreateProduct(ctx context.Context, productID, name string, stock int) (Product, error) {
	now := time.Now().UTC()
	model := productModel{ProductID: productID, Name: name, Stock: stock, CreatedAt: now, UpdatedAt: now}
	if err := s.db.WithContext(ctx).Create(&model).Error; err != nil {
		return Product{}, err
	}
	return mapProduct(model), nil
}

func (s *Store) UpdateProduct(ctx context.Context, productID, name string, stock int) (Product, error) {
	updates := map[string]any{"name": name, "stock": stock, "updated_at": time.Now().UTC()}
	if err := s.db.WithContext(ctx).Model(&productModel{}).Where("product_id = ?", productID).Updates(updates).Error; err != nil {
		return Product{}, err
	}

	var model productModel
	if err := s.db.WithContext(ctx).Where("product_id = ?", productID).First(&model).Error; err != nil {
		return Product{}, err
	}

	return mapProduct(model), nil
}

func (s *Store) DeleteProduct(ctx context.Context, productID string) error {
	result := s.db.WithContext(ctx).Where("product_id = ?", productID).Delete(&productModel{})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

func (s *Store) GetProduct(ctx context.Context, productID string) (Product, error) {
	var model productModel
	if err := s.db.WithContext(ctx).Where("product_id = ?", productID).First(&model).Error; err != nil {
		return Product{}, err
	}
	return mapProduct(model), nil
}

func (s *Store) ListProducts(ctx context.Context) ([]Product, error) {
	var models []productModel
	if err := s.db.WithContext(ctx).Order("product_id ASC").Find(&models).Error; err != nil {
		return nil, err
	}

	products := make([]Product, 0, len(models))
	for _, model := range models {
		products = append(products, mapProduct(model))
	}

	return products, nil
}

func (s *Store) SetStock(ctx context.Context, productID string, quantity int) error {
	result := s.db.WithContext(ctx).Model(&productModel{}).Where("product_id = ?", productID).Updates(map[string]any{"stock": quantity, "updated_at": time.Now().UTC()})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

func (s *Store) AddStock(ctx context.Context, productID string, quantity int) (int, error) {
	result := s.db.WithContext(ctx).Model(&productModel{}).Where("product_id = ?", productID).
		Updates(map[string]any{"stock": gorm.Expr("stock + ?", quantity), "updated_at": time.Now().UTC()})
	if result.Error != nil {
		return 0, result.Error
	}
	if result.RowsAffected == 0 {
		return 0, gorm.ErrRecordNotFound
	}

	var model productModel
	if err := s.db.WithContext(ctx).Select("stock").Where("product_id = ?", productID).First(&model).Error; err != nil {
		return 0, err
	}

	return model.Stock, nil
}

func (s *Store) GetStock(ctx context.Context, productID string) (int, error) {
	var model productModel
	if err := s.db.WithContext(ctx).Select("stock").Where("product_id = ?", productID).First(&model).Error; err != nil {
		return 0, err
	}
	return model.Stock, nil
}

func (s *Store) Close() error {
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

func mapProduct(model productModel) Product {
	return Product{
		ProductID: model.ProductID,
		Name:      model.Name,
		Stock:     model.Stock,
		CreatedAt: model.CreatedAt,
		UpdatedAt: model.UpdatedAt,
	}
}
