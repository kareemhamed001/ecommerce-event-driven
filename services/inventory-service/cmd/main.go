package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/configs"
	"github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/infra/kafka"
	redisstore "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/infra/persistence/redis"
)

func main() {
	cfg := configs.LoadConfig()

	store, err := redisstore.NewStore(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		log.Fatal("Failed to create inventory redis store:", err)
	}
	defer store.Close()

	consumer, err := kafka.NewConsumer(cfg.KafkaBroker, store)
	if err != nil {
		log.Fatal("Failed to create Kafka consumer:", err)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		errCh <- consumer.ConsumeOrders(ctx)
	}()

	log.Println("Inventory service started")

	select {
	case <-ctx.Done():
		log.Println("Shutdown signal received")
	case err := <-errCh:
		if err != nil && ctx.Err() == nil {
			log.Printf("Consumer stopped unexpectedly: %v", err)
		}
	}

	log.Println("Inventory service stopped")
}
