package redis

import (
	"context"
	"strconv"
	"sync"
	"time"

	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	redislib "github.com/redis/go-redis/v9"
)

type Store struct {
	client *redislib.Client
	mu     sync.Mutex
}

func NewStore(addr, password string, db int) (*Store, error) {
	client := redislib.NewClient(&redislib.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})

	if err := client.Ping(context.Background()).Err(); err != nil {
		return nil, err
	}

	s := &Store{client: client}
	if err := s.seedInitialStock(context.Background()); err != nil {
		_ = client.Close()
		return nil, err
	}

	return s, nil
}

func (s *Store) seedInitialStock(ctx context.Context) error {
	initial := map[string]int{
		"prod-1": 100,
		"prod-2": 80,
		"prod-3": 50,
	}

	for productID, qty := range initial {
		key := "stock:" + productID
		if err := s.client.SetNX(ctx, key, qty, 0).Err(); err != nil {
			return err
		}
	}

	return nil
}

func (s *Store) Reserve(ctx context.Context, orderID string, items []events.OrderItem) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, item := range items {
		key := "stock:" + item.ProductID
		value, err := s.client.Get(ctx, key).Result()
		if err != nil {
			if err == redislib.Nil {
				return false, nil
			}
			return false, err
		}

		available, err := strconv.Atoi(value)
		if err != nil {
			return false, err
		}

		if available < item.Quantity {
			return false, nil
		}
	}

	pipe := s.client.TxPipeline()
	for _, item := range items {
		key := "stock:" + item.ProductID
		pipe.DecrBy(ctx, key, int64(item.Quantity))
	}
	pipe.HSet(ctx, "reservation:"+orderID, "status", "reserved")

	if _, err := pipe.Exec(ctx); err != nil {
		return false, err
	}

	return true, nil
}

func (s *Store) IsEventProcessed(ctx context.Context, eventID string) (bool, error) {
	key := "processed_event:" + eventID
	exists, err := s.client.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}

	return exists == 1, nil
}

func (s *Store) MarkEventProcessed(ctx context.Context, eventID string) error {
	key := "processed_event:" + eventID
	return s.client.Set(ctx, key, 1, 24*time.Hour).Err()
}

func (s *Store) Close() error {
	return s.client.Close()
}
