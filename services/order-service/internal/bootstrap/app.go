package bootstrap

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/kareemhamed001/ecommerce-event-driven/services/order-service/configs"
	orderapp "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/application/order"
	httpinfra "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/infra/http"
	"github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/infra/kafka"
	orderpostgres "github.com/kareemhamed001/ecommerce-event-driven/services/order-service/internal/infra/persistence/postgres"
)

func Run() {
	cfg := configs.LoadConfig()

	producer, err := kafka.NewProducer(cfg.KafkaBroker)
	if err != nil {
		log.Fatal("Failed to create Kafka producer:", err)
	}
	defer producer.Close()

	orderRepo, err := orderpostgres.NewOrderRepository(cfg.OrderDBDSN)
	if err != nil {
		log.Fatal("Failed to create order repository:", err)
	}
	defer orderRepo.Close()

	orderService := orderapp.NewService(orderRepo)

	inventoryConsumer, err := kafka.NewInventoryConsumer(cfg.KafkaBroker, orderService)
	if err != nil {
		log.Fatal("Failed to create order inventory consumer:", err)
	}
	defer inventoryConsumer.Close()

	router := httpinfra.NewRouter(orderRepo)

	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	relay := kafka.NewOutboxRelay(orderRepo, producer, 500*time.Millisecond, 100)
	go relay.Run(appCtx)
	go func() {
		if err := inventoryConsumer.Consume(appCtx); err != nil && appCtx.Err() == nil {
			log.Printf("Order inventory consumer stopped unexpectedly: %v", err)
		}
	}()

	address := ":" + cfg.HTTPPort
	server := &http.Server{
		Addr:    address,
		Handler: router,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("Order service listening on %s", address)
		errCh <- server.ListenAndServe()
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case <-ctx.Done():
		appCancel()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("Order service shutdown error: %v", err)
		}
	case err := <-errCh:
		appCancel()
		if err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}
}
