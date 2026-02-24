package bootstrap

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/configs"
	inventoryapp "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/application/inventory"
	httpinfra "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/infra/http"
	"github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/infra/kafka"
	inventorypostgres "github.com/kareemhamed001/ecommerce-event-driven/services/inventory-service/internal/infra/persistence/postgres"
)

func Run() {
	cfg := configs.LoadConfig()

	store, err := inventorypostgres.NewStore(cfg.InventoryDBDSN)
	if err != nil {
		log.Fatal("Failed to create inventory postgres store:", err)
	}
	defer store.Close()

	appService := inventoryapp.NewService(newPostgresRepositoryAdapter(store))

	consumer, err := kafka.NewConsumer(cfg.KafkaBroker, appService)
	if err != nil {
		log.Fatal("Failed to create Kafka consumer:", err)
	}
	defer consumer.Close()

	router := httpinfra.NewRouter(appService)
	httpServer := &http.Server{
		Addr:    ":" + cfg.HTTPPort,
		Handler: router,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)
	go func() {
		errCh <- consumer.ConsumeOrders(ctx)
	}()
	go func() {
		log.Printf("Inventory HTTP listening on :%s", cfg.HTTPPort)
		errCh <- httpServer.ListenAndServe()
	}()

	log.Println("Inventory service started")

	select {
	case <-ctx.Done():
		log.Println("Shutdown signal received")
	case err := <-errCh:
		if err != nil && err != http.ErrServerClosed && ctx.Err() == nil {
			log.Printf("Consumer stopped unexpectedly: %v", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("Inventory HTTP shutdown error: %v", err)
	}

	log.Println("Inventory service stopped")
}
