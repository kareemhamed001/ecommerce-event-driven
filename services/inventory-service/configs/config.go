package configs

import (
	"os"
	"strconv"
)

type Config struct {
	KafkaBroker   string
	RedisAddr     string
	RedisPassword string
	RedisDB       int
}

func LoadConfig() *Config {
	redisDB, err := strconv.Atoi(getEnv("INVENTORY_REDIS_DB", "0"))
	if err != nil {
		redisDB = 0
	}

	return &Config{
		KafkaBroker:   getEnv("KAFKA_BROKER", "localhost:9092"),
		RedisAddr:     getEnv("INVENTORY_REDIS_ADDR", "localhost:6380"),
		RedisPassword: getEnv("INVENTORY_REDIS_PASSWORD", ""),
		RedisDB:       redisDB,
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
