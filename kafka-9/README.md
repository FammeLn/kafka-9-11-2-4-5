# KafkaPipelineDemo-Chapter9

Учебный Maven-проект (Java 17+) для практической демонстрации главы 9  
**«Building Data Pipelines»** из книги **Kafka: The Definitive Guide (2nd Edition)**.

## 1. Быстрый запуск одним скриптом (рекомендуется)

```bash
cd kafka-9
chmod +x run-demo.sh
./run-demo.sh
```

Скрипт автоматически:
- поднимет локальный Kafka в Docker (`apache/kafka:3.8.0`);
- создаст топики `click-events`, `click-events-processed`, `click-events-dlq`;
- запустит `mvn compile exec:java`;
- остановит и удалит Kafka-контейнер после завершения.

## 2. Ручной запуск Kafka и создание топиков

Ниже пример с локальным Kafka-брокером на `localhost:9092` (один брокер для демо).

```bash
# Входной топик (source)
kafka-topics.sh --bootstrap-server localhost:9092 --create \
  --topic click-events --partitions 3 --replication-factor 1

# Выходной топик после трансформации (optional sink topic)
kafka-topics.sh --bootstrap-server localhost:9092 --create \
  --topic click-events-processed --partitions 3 --replication-factor 1

# DLQ-топик для ошибочных сообщений (failure handling)
kafka-topics.sh --bootstrap-server localhost:9092 --create \
  --topic click-events-dlq --partitions 3 --replication-factor 1
```

> Если топики уже есть, добавьте `--if-not-exists` или пропустите шаг.

## 3. Запуск демо (если Kafka уже поднят отдельно)

```bash
cd kafka-9
mvn compile exec:java
```

## 4. Что ожидать в консоли и в `pipeline-sink.log`

В консоли будут сообщения вроде:

- `[PRODUCER] ✅ Timeliness: сообщение отправлено за 8 мс (partition=1, offset=42)`
- `[CONSUMER] 🔄 Transformation (SMT-style): добавлено поле "processed": true`
- `[CONSUMER] 📦 Reliability: offset committed`
- `[CONSUMER] ⚠️ Failure handling: сообщение отправлено в DLQ`

В файле `pipeline-sink.log`:

- Трансформированные JSON-сообщения.
- Записи об ошибках (`status=FAILED`) для демонстрации failure handling.

## Архитектура демо

1. **Producer** (`DemoClickProducer`) имитирует источник событий пользовательских кликов.
2. **Consumer + Transformation** (`PipelineConsumerTransformer`) читает, обогащает событие (SMT-style), коммитит offset вручную.
3. **Sink** записывает результат в `pipeline-sink.log` и опционально в топик `click-events-processed`.

## Как это связано с главой 9

- **Timeliness**: producer измеряет latency отправки каждого сообщения (в мс).
- **Reliability**: `acks=all`, `retries=3`, `enable.idempotence=true`; у consumer ручной commit (`enable.auto.commit=false`).
- **High and varying throughput**: producer использует `compression.type=snappy` и отправляет события с плавающим интервалом (~500 мс в среднем, с burst-паттернами).
- **Data formats**: события идут в JSON со schema/version-полем.
- **Transformations**: consumer добавляет поля `processed`, `processedAt`, `pipelineStage` (аналог SMT-подхода).
- **Failure handling**: некорректные payload перехватываются, логируются и отправляются в DLQ-топик.
- **Coupling and agility**: source/transform/sink разделены по этапам и топикам, что снижает связность и упрощает эволюцию пайплайна.
- **Custom Producer+Consumer vs Kafka Connect**:
  - **Писать свой код** стоит, когда нужна сложная доменная логика, нестандартная трансформация, кастомная обработка ошибок.
  - **Kafka Connect** лучше, когда нужен быстрый, стандартизированный ingestion/egress с готовыми коннекторами и SMT без написания большого количества кода.
