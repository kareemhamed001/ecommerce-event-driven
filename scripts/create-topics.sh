#!/bin/bash
set -euo pipefail

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 10

# Create topics using docker exec
docker exec kafka kafka-topics --create --if-not-exists --topic orders --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --topic payments --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --topic inventory --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --topic shipping --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --topic notifications --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --topic shipping.dlq --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --create --if-not-exists --topic notifications.dlq --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

echo "Topics created successfully!"