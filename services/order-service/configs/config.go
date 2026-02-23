package configs

import (
	"os"
)

type Config struct {
	KafkaBroker string
	HTTPPort    string
	OrderDBDSN  string
}

func LoadConfig() *Config {
	return &Config{
		KafkaBroker: getEnv("KAFKA_BROKER", "localhost:9092"),
		HTTPPort:    getEnv("HTTP_PORT", "8081"),
		OrderDBDSN:  getEnv("ORDER_DB_DSN", "postgres://order_user:order_pass@localhost:5433/order_db?sslmode=disable"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
