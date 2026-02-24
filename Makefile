SHELL := /bin/bash

.PHONY: setup wait-kafka topics build run-order run-inventory run-payment run-shipping run-notification

setup:
	docker compose up -d

wait-kafka:
	@echo "Waiting for Kafka broker to be ready..."
	@for i in {1..30}; do \
		docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 >/dev/null 2>&1 && { echo "Kafka is ready"; exit 0; }; \
		echo "Kafka not ready yet, retrying..."; \
		sleep 2; \
	done; \
	echo "Kafka did not become ready in time"; \
	exit 1

topics: wait-kafka
	./scripts/create-topics.sh

build:
	go build ./...

run-order: wait-kafka
	go run ./services/order-service/cmd/main.go

run-inventory: wait-kafka
	go run ./services/inventory-service/cmd/main.go

run-payment: wait-kafka
	go run ./services/payment-service/cmd/main.go

run-shipping: wait-kafka
	go run ./services/shipping-service/cmd/main.go

run-notification: wait-kafka
	go run ./services/notification-service/cmd/main.go

run:
	make run-order &
	make run-inventory &
	make run-payment &
	make run-shipping &
	make run-notification &
	wait