#!/usr/bin/env bash
set -euo pipefail

# RU: Скрипт-обертка для полного демо: Kafka -> топики -> Java app.
# EN: Wrapper script for end-to-end demo: Kafka -> topics -> Java app.

CONTAINER_NAME="kafka-demo-ch9"
KAFKA_IMAGE="apache/kafka:3.8.0"
BOOTSTRAP="localhost:9092"

cleanup() {
  if docker ps -a --format '{{.Names}}' | grep -qx "$CONTAINER_NAME"; then
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    echo "[SCRIPT] 🧹 Kafka container removed: $CONTAINER_NAME"
  fi
}

if ! command -v docker >/dev/null 2>&1; then
  echo "[SCRIPT] ❌ Docker is required but not found."
  exit 1
fi

if ! command -v mvn >/dev/null 2>&1; then
  echo "[SCRIPT] ❌ Maven is required but not found."
  exit 1
fi

trap cleanup EXIT

echo "[SCRIPT] 🚀 Starting local Kafka ($KAFKA_IMAGE)..."
cleanup
docker run -d --name "$CONTAINER_NAME" \
  -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  "$KAFKA_IMAGE" >/dev/null

echo "[SCRIPT] ⏳ Waiting for Kafka on $BOOTSTRAP..."
for _ in $(seq 1 90); do
  if (echo >/dev/tcp/localhost/9092) >/dev/null 2>&1; then
    echo "[SCRIPT] ✅ Kafka is up."
    break
  fi
  sleep 2
done

if ! (echo >/dev/tcp/localhost/9092) >/dev/null 2>&1; then
  echo "[SCRIPT] ❌ Kafka did not become ready in time."
  exit 1
fi

echo "[SCRIPT] 🧱 Creating demo topics..."
docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic click-events --partitions 3 --replication-factor 1 >/dev/null
docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic click-events-processed --partitions 3 --replication-factor 1 >/dev/null
docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic click-events-dlq --partitions 3 --replication-factor 1 >/dev/null
echo "[SCRIPT] ✅ Topics ready."

echo "[SCRIPT] ▶️ Running Maven demo..."
mvn -q compile exec:java

echo "[SCRIPT] ✅ Done. Check pipeline-sink.log"
