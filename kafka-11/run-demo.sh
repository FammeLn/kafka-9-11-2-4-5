#!/usr/bin/env bash
set -euo pipefail

# RU: Скрипт запуска главы 11:
#     insecure -> поднимаем простой Kafka без security и запускаем сравнение.
#     secure   -> ожидаем уже настроенный secure Kafka и запускаем SSL+SASL+ACL demo.
# EN: Chapter 11 launcher:
#     insecure -> start plain Kafka for baseline comparison.
#     secure   -> run against preconfigured secure Kafka cluster.

MODE="${1:-insecure}"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

KAFKA_IMAGE="apache/kafka:3.8.0"
KAFKA_CONTAINER_NAME="kafka-security-demo-insecure"
DEFAULT_BOOTSTRAP="localhost:9092"

cleanup_insecure_container() {
  if docker ps -a --format '{{.Names}}' | grep -qx "$KAFKA_CONTAINER_NAME"; then
    docker rm -f "$KAFKA_CONTAINER_NAME" >/dev/null 2>&1 || true
    echo "[SCRIPT] 🧹 Removed container: $KAFKA_CONTAINER_NAME"
  fi
}

require_command() {
  local cmd="$1"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "[SCRIPT] ❌ Required command not found: $cmd"
    exit 1
  fi
}

wait_for_local_kafka() {
  for _ in $(seq 1 90); do
    if (echo >/dev/tcp/localhost/9092) >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  return 1
}

run_maven() {
  local demo_mode="$1"

  local opts=(
    "-Ddemo.mode=$demo_mode"
    "-Ddemo.bootstrap.servers=${DEMO_BOOTSTRAP_SERVERS:-$DEFAULT_BOOTSTRAP}"
    "-Ddemo.topic.allowed=${DEMO_ALLOWED_TOPIC:-security-demo-allowed}"
    "-Ddemo.topic.denied=${DEMO_DENIED_TOPIC:-security-demo-restricted}"
    "-Ddemo.group.id=${DEMO_GROUP_ID:-security-demo-group}"
  )

  if [[ "$demo_mode" == "secure" || "$demo_mode" == "both" ]]; then
    opts+=(
      "-Ddemo.ssl.truststore.location=${DEMO_SSL_TRUSTSTORE_LOCATION:-}"
      "-Ddemo.ssl.truststore.password=${DEMO_SSL_TRUSTSTORE_PASSWORD:-}"
      "-Ddemo.ssl.keystore.location=${DEMO_SSL_KEYSTORE_LOCATION:-}"
      "-Ddemo.ssl.keystore.password=${DEMO_SSL_KEYSTORE_PASSWORD:-}"
      "-Ddemo.ssl.key.password=${DEMO_SSL_KEY_PASSWORD:-}"
      "-Ddemo.sasl.allowed.username=${DEMO_SASL_ALLOWED_USERNAME:-app-ok}"
      "-Ddemo.sasl.allowed.password=${DEMO_SASL_ALLOWED_PASSWORD:-}"
      "-Ddemo.sasl.denied.username=${DEMO_SASL_DENIED_USERNAME:-app-denied}"
      "-Ddemo.sasl.denied.password=${DEMO_SASL_DENIED_PASSWORD:-}"
    )
  fi

  (cd "$PROJECT_DIR" && mvn -q compile exec:java "${opts[@]}")
}

run_insecure_mode() {
  require_command docker
  require_command mvn

  trap cleanup_insecure_container EXIT
  cleanup_insecure_container

  echo "[SCRIPT] 🚀 Starting insecure Kafka container for baseline comparison..."
  docker run -d --name "$KAFKA_CONTAINER_NAME" \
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
  if ! wait_for_local_kafka; then
    echo "[SCRIPT] ❌ Kafka did not become ready in time."
    exit 1
  fi
  echo "[SCRIPT] ✅ Kafka is up."

  echo "[SCRIPT] 🧱 Creating demo topics..."
  docker exec "$KAFKA_CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic "${DEMO_ALLOWED_TOPIC:-security-demo-allowed}" --partitions 1 --replication-factor 1 >/dev/null

  docker exec "$KAFKA_CONTAINER_NAME" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic "${DEMO_DENIED_TOPIC:-security-demo-restricted}" --partitions 1 --replication-factor 1 >/dev/null
  echo "[SCRIPT] ✅ Topics ready."

  echo "[SCRIPT] ▶️ Running insecure demo..."
  run_maven insecure
}

run_secure_mode() {
  require_command mvn
  echo "[SCRIPT] 🔐 Running secure demo against external secure Kafka cluster..."
  echo "[SCRIPT] ℹ️ Ensure DEMO_SSL_* and DEMO_SASL_* environment variables are set."
  run_maven secure
}

case "$MODE" in
  insecure)
    run_insecure_mode
    ;;
  secure)
    run_secure_mode
    ;;
  both)
    run_insecure_mode
    run_secure_mode
    ;;
  *)
    echo "Usage: $0 [insecure|secure|both]"
    exit 1
    ;;
esac

echo "[SCRIPT] ✅ Done."
