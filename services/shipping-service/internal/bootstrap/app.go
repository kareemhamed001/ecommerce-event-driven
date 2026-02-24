package bootstrap

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/kareemhamed001/ecommerce-event-driven/services/shipping-service/configs"
	shippingapp "github.com/kareemhamed001/ecommerce-event-driven/services/shipping-service/internal/application/shipping"
	"github.com/kareemhamed001/ecommerce-event-driven/services/shipping-service/internal/infra/kafka"
	shippingmongo "github.com/kareemhamed001/ecommerce-event-driven/services/shipping-service/internal/infra/persistence/mongo"
)

func Run() {
	cfg := configs.LoadConfig()

	repo, err := shippingmongo.NewShipmentRepository(cfg.MongoURI, cfg.MongoDB)
	if err != nil {
		log.Fatal("shipping: failed to create shipment repository:", err)
	}
	defer repo.Close(context.Background())

	appService := shippingapp.NewService(repo)

	consumer, err := kafka.NewConsumer(cfg.KafkaBroker, appService)
	if err != nil {
		log.Fatal("shipping: failed to create consumer:", err)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Println("shipping: service started")
	if err := consumer.Consume(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("shipping: consume loop failed: %v", err)
	}

	log.Println("shipping: service stopped")
}
