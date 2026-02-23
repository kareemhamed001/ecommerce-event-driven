SHELL := /bin/bash

.PHONY: setup topics build run-order run-inventory run-payment run-shipping run-notification

setup:
	docker compose up -d

topics:
	./scripts/create-topics.sh

build:
	go build ./...

run-order:
	go run ./services/order-service/cmd/main.go

run-inventory:
	go run ./services/inventory-service/cmd/main.go

run-payment:
	go run ./services/payment-service/cmd/main.go

run-shipping:
	go run ./services/shipping-service/cmd/main.go

run-notification:
	go run ./services/notification-service/cmd/main.go
