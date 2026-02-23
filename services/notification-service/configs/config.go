package configs

import "os"

type Config struct {
	KafkaBroker string
	MongoURI    string
	MongoDB     string
}

func LoadConfig() *Config {
	return &Config{
		KafkaBroker: getEnv("KAFKA_BROKER", "localhost:9092"),
		MongoURI:    getEnv("NOTIFICATION_MONGO_URI", "mongodb://localhost:27019"),
		MongoDB:     getEnv("NOTIFICATION_MONGO_DB", "notification_db"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
