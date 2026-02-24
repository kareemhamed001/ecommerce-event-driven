package bootstrap

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/configs"
	paymentapp "github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/application/payment"
	paymentgateway "github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/infra/gateway"
	"github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/infra/kafka"
	paymentpostgres "github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/infra/persistence/postgres"
)

func Run() {
	cfg := configs.LoadConfig()

	repo, err := paymentpostgres.NewPaymentRepository(cfg.PaymentDBDSN)
	if err != nil {
		log.Fatal("payment: failed to create payment repository:", err)
	}
	defer repo.Close()

	appService := paymentapp.NewService(repo, paymentgateway.NewRandomGateway())

	consumer, err := kafka.NewConsumer(cfg.KafkaBroker, appService)
	if err != nil {
		log.Fatal("payment: failed to create consumer:", err)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Println("payment: service started")
	if err := consumer.Consume(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("payment: consume loop failed: %v", err)
	}

	log.Println("payment: service stopped")
}
