# Ecommerce Event-Driven Architecture with Kafka

This project implements an ecommerce workflow using Kafka-based asynchronous communication between services.

## Architecture Overview

Services and responsibilities:

- **Order Service**: exposes HTTP API for end users and publishes `OrderCreated`
- **Inventory Service**: consumes `OrderCreated`, reserves stock, publishes `InventoryReserved`
- **Payment Service**: consumes `InventoryReserved`, processes payment, publishes `PaymentProcessed`
- **Shipping Service**: consumes `PaymentProcessed`, handles shipment, publishes shipping events
- **Notification Service**: consumes `shipping` and `notifications` topics and logs user notifications

## Database per Service

- **Order Service** → PostgreSQL (`order-db`) for transactional order records
- **Inventory Service** → PostgreSQL (`inventory-db`) for product catalog, stock, and reservation state
- **Payment Service** → PostgreSQL (`payment-db`) for payment ledger records
- **Shipping Service** → MongoDB (`shipping-db`) for shipment event documents
- **Notification Service** → MongoDB (`notification-db`) for persisted notification messages

## End-to-End Event Flow

1. End user calls `POST /orders` on Order Service
2. Order Service publishes to `orders`
3. Inventory Service consumes `orders` and publishes to `inventory`
4. Payment Service consumes `inventory` and publishes to `payments`
5. Shipping Service consumes `payments` and publishes to `shipping` + `notifications`
6. Notification Service consumes notifications and outputs delivery messages

## Topics

- `orders`
- `inventory`
- `payments`
- `shipping`
- `notifications`

## Prerequisites

- Docker + Docker Compose
- Go 1.22+

## Run Locally

1. Start infrastructure:

   ```bash
   make setup
   ```

This starts Kafka plus all service databases.

2. Create topics:

   ```bash
   make topics
   ```

3. Run services (one terminal per service):

   ```bash
   make run-order
   make run-inventory
   make run-payment
   make run-shipping
   make run-notification
   ```

## End User API

`Order Service` is the entrypoint for users.

- **Endpoint**: `POST http://localhost:8081/orders`
- **Payload**:

  ```json
  {
    "user_id": "user-123",
    "items": [
      { "product_id": "prod-1", "quantity": 2, "price": 10.5 },
      { "product_id": "prod-2", "quantity": 1, "price": 30.0 }
    ]
  }
  ```

- **Example**:

  ```bash
  curl -X POST http://localhost:8081/orders \
     -H "Content-Type: application/json" \
     -d '{"user_id":"user-123","items":[{"product_id":"prod-1","quantity":2,"price":10.5}]}'
  ```

- **Order status check**: `GET http://localhost:8081/orders/{order_id}`
  - Initial status after create: `pending_stock`
  - Becomes `confirmed` when inventory is reserved
  - Becomes `rejected_no_stock` when stock is insufficient

## Inventory Product & Stock API

`Inventory Service` also exposes HTTP endpoints for stock administration (default port `8082`).

- **Create product**
  - `POST http://localhost:8082/inventory/products`
  - Payload:

    ```json
    { "product_id": "prod-10", "name": "Keyboard", "stock": 200 }
    ```

- **List products**
  - `GET http://localhost:8082/inventory/products`

- **Get product**
  - `GET http://localhost:8082/inventory/products/prod-10`

- **Update product**
  - `PUT http://localhost:8082/inventory/products/prod-10`
  - Payload:

    ```json
    { "name": "Mechanical Keyboard", "stock": 250 }
    ```

- **Delete product**
  - `DELETE http://localhost:8082/inventory/products/prod-10`

- **Set stock quantity**
  - `POST http://localhost:8082/inventory/stock/set`
  - Payload:

    ```json
    { "product_id": "prod-10", "quantity": 200 }
    ```

- **Add stock quantity**
  - `POST http://localhost:8082/inventory/stock/add`
  - Payload:

    ```json
    { "product_id": "prod-10", "quantity": 25 }
    ```

- **Get current stock**
  - `GET http://localhost:8082/inventory/stock/prod-10`

## Inspecting Kafka Messages

- Kafka UI: http://localhost:8080
- CLI:

  ```bash
  docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning
  docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic inventory --from-beginning
  docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic payments --from-beginning
  docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic shipping --from-beginning
  docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic notifications --from-beginning
  ```

## Best-Practice Decisions Applied

- Consumer groups per service (`*-service-group`) for horizontal scaling.
- Shared Kafka helpers for consistent producer and consumer configuration.
- Message keys set to `order_id` to preserve partition locality per order.
- Graceful shutdown via `context` + OS signal handling.
- Idempotent topic creation script with `--if-not-exists`.
- Database-per-service ownership to preserve loose coupling and independent scaling.

## Reliability Patterns Implemented

- **Transactional Outbox (Order Service)**:
  - `POST /orders` stores both order row and outbound event in one DB transaction.
  - Background relay publishes outbox records to Kafka and marks them as published.
  - Files: `services/order-service/internal/infra/persistence/postgres/order_repository.go`, `services/order-service/internal/infra/kafka/outbox_relay.go`.

- **Idempotent Consumers**:
  - Inventory service tracks processed event IDs in PostgreSQL to prevent duplicate stock reservations.
  - Payment service tracks processed event IDs in PostgreSQL to prevent duplicate payments.
  - Files: `services/inventory-service/internal/infra/persistence/postgres/store.go`, `services/inventory-service/internal/infra/kafka/consumer.go`, `services/payment-service/internal/infra/persistence/postgres/payment_repository.go`, `services/payment-service/internal/infra/kafka/consumer.go`.
