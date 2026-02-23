package configs

import "os"

type Config struct {
	KafkaBroker  string
	PaymentDBDSN string
}

func LoadConfig() *Config {
	return &Config{
		KafkaBroker:  getEnv("KAFKA_BROKER", "localhost:9092"),
		PaymentDBDSN: getEnv("PAYMENT_DB_DSN", "postgres://payment_user:payment_pass@localhost:5434/payment_db?sslmode=disable"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
