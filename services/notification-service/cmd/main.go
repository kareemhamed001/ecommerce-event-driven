package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/kareemhamed001/ecommerce-event-driven/services/notification-service/configs"
	"github.com/kareemhamed001/ecommerce-event-driven/services/notification-service/internal/infra/kafka"
	notificationmongo "github.com/kareemhamed001/ecommerce-event-driven/services/notification-service/internal/infra/persistence/mongo"
)

func main() {
	cfg := configs.LoadConfig()

	repo, err := notificationmongo.NewNotificationRepository(cfg.MongoURI, cfg.MongoDB)
	if err != nil {
		log.Fatal("notification: failed to create notification repository:", err)
	}
	defer repo.Close(context.Background())

	consumer, err := kafka.NewConsumer(cfg.KafkaBroker, repo)
	if err != nil {
		log.Fatal("notification: failed to create consumer:", err)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Println("notification: service started")
	if err := consumer.Consume(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("notification: consume loop failed: %v", err)
	}

	log.Println("notification: service stopped")
}
