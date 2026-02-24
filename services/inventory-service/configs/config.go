package configs

import (
	"os"
)

type Config struct {
	KafkaBroker    string
	InventoryDBDSN string
	HTTPPort       string
}

func LoadConfig() *Config {
	return &Config{
		KafkaBroker:    getEnv("KAFKA_BROKER", "localhost:9092"),
		InventoryDBDSN: getEnv("INVENTORY_DB_DSN", "postgres://inventory_user:inventory_pass@localhost:5435/inventory_db?sslmode=disable"),
		HTTPPort:       getEnv("INVENTORY_HTTP_PORT", "8082"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
