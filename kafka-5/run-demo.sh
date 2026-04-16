#!/usr/bin/env bash
set -euo pipefail

CONTAINER_NAME="kafka-streams-ktable-demo-ch5"
KAFKA_IMAGE="apache/kafka:3.8.0"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

cleanup() {
  if docker ps -a --format '{{.Names}}' | grep -qx "$CONTAINER_NAME"; then
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
    echo "[SCRIPT] 🧹 Removed Kafka container: $CONTAINER_NAME"
  fi
}

require_command() {
  local cmd="$1"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "[SCRIPT] ❌ Required command not found: $cmd"
    exit 1
  fi
}

wait_for_kafka() {
  for _ in $(seq 1 90); do
    if (echo >/dev/tcp/localhost/9092) >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  return 1
}

require_command docker
require_command mvn
trap cleanup EXIT

cleanup
echo "[SCRIPT] 🚀 Starting Kafka container ($KAFKA_IMAGE)..."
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

echo "[SCRIPT] ⏳ Waiting for Kafka on localhost:9092..."
if ! wait_for_kafka; then
  echo "[SCRIPT] ❌ Kafka did not become ready in time."
  exit 1
fi
echo "[SCRIPT] ✅ Kafka is up."

echo "[SCRIPT] 🧱 Creating topics..."
docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic purchases --partitions 3 --replication-factor 1 >/dev/null
docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic departments --partitions 3 --replication-factor 1 >/dev/null
docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic departments-global --partitions 3 --replication-factor 1 >/dev/null
docker exec "$CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic sales-per-dept --partitions 3 --replication-factor 1 >/dev/null
echo "[SCRIPT] ✅ Topics ready."

echo "[SCRIPT] ▶️ Running Kafka Streams KTable demo..."
(cd "$PROJECT_DIR" && mvn -q compile exec:java)

echo "[SCRIPT] ✅ Done."
