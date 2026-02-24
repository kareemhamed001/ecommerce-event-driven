package bootstrap

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	inventoryapp "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/application/inventory"
	inventorydomain "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/domain/inventory"
	inventorypostgres "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/infra/persistence/postgres"
	"gorm.io/gorm"
)

type postgresRepositoryAdapter struct {
	store *inventorypostgres.Store
}

func newPostgresRepositoryAdapter(store *inventorypostgres.Store) *postgresRepositoryAdapter {
	return &postgresRepositoryAdapter{store: store}
}

func (a *postgresRepositoryAdapter) Reserve(ctx context.Context, orderID string, items []events.OrderItem) (bool, error) {
	return a.store.Reserve(ctx, orderID, items)
}

func (a *postgresRepositoryAdapter) IsEventProcessed(ctx context.Context, eventID string) (bool, error) {
	return a.store.IsEventProcessed(ctx, eventID)
}

func (a *postgresRepositoryAdapter) MarkEventProcessed(ctx context.Context, eventID string) error {
	return a.store.MarkEventProcessed(ctx, eventID)
}

func (a *postgresRepositoryAdapter) CreateProduct(ctx context.Context, productID, name string, stock int) (inventoryapp.Product, error) {
	product, err := a.store.CreateProduct(ctx, productID, name, stock)
	if err != nil {
		if pgErr, ok := err.(*pgconn.PgError); ok && pgErr.Code == "23505" {
			return inventoryapp.Product{}, inventoryapp.ErrProductExists
		}
		return inventoryapp.Product{}, err
	}
	return mapProduct(product), nil
}

func (a *postgresRepositoryAdapter) UpdateProduct(ctx context.Context, productID, name string, stock int) (inventoryapp.Product, error) {
	product, err := a.store.UpdateProduct(ctx, productID, name, stock)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return inventoryapp.Product{}, inventorydomain.ErrProductNotFound
		}
		return inventoryapp.Product{}, err
	}
	return mapProduct(product), nil
}

func (a *postgresRepositoryAdapter) DeleteProduct(ctx context.Context, productID string) error {
	err := a.store.DeleteProduct(ctx, productID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return inventorydomain.ErrProductNotFound
	}
	return err
}

func (a *postgresRepositoryAdapter) GetProduct(ctx context.Context, productID string) (inventoryapp.Product, error) {
	product, err := a.store.GetProduct(ctx, productID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return inventoryapp.Product{}, inventorydomain.ErrProductNotFound
		}
		return inventoryapp.Product{}, err
	}
	return mapProduct(product), nil
}

func (a *postgresRepositoryAdapter) ListProducts(ctx context.Context) ([]inventoryapp.Product, error) {
	products, err := a.store.ListProducts(ctx)
	if err != nil {
		return nil, err
	}

	result := make([]inventoryapp.Product, 0, len(products))
	for _, product := range products {
		result = append(result, mapProduct(product))
	}
	return result, nil
}

func (a *postgresRepositoryAdapter) SetStock(ctx context.Context, productID string, quantity int) error {
	err := a.store.SetStock(ctx, productID, quantity)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return inventorydomain.ErrProductNotFound
	}
	return err
}

func (a *postgresRepositoryAdapter) AddStock(ctx context.Context, productID string, quantity int) (int, error) {
	stock, err := a.store.AddStock(ctx, productID, quantity)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, inventorydomain.ErrProductNotFound
	}
	return stock, err
}

func (a *postgresRepositoryAdapter) GetStock(ctx context.Context, productID string) (int, error) {
	stock, err := a.store.GetStock(ctx, productID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, inventorydomain.ErrProductNotFound
	}
	return stock, err
}

func mapProduct(product inventorypostgres.Product) inventoryapp.Product {
	return inventoryapp.Product{
		ProductID: product.ProductID,
		Name:      product.Name,
		Stock:     product.Stock,
		CreatedAt: product.CreatedAt,
		UpdatedAt: product.UpdatedAt,
	}
}

var _ inventoryapp.Repository = (*postgresRepositoryAdapter)(nil)
