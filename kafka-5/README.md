# KafkaStreamsKTableDemo-Chapter5

Учебный Maven-проект (Java 17+) для демонстрации главы 5  
**«The KTable API»** из книги **Kafka Streams in Action**.

## Быстрый запуск скриптом

```bash
cd kafka-5
chmod +x run-demo.sh
./run-demo.sh
```

Скрипт:
1. Поднимает Kafka 3.8.0 (Docker, KRaft).
2. Создаёт топики `purchases`, `departments`, `departments-global`, `sales-per-dept`.
3. Запускает `mvn compile exec:java`.
4. Удаляет контейнер после завершения.

---

## 1. Запуск Kafka + создание топиков (вручную)

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic purchases --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic departments --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic departments-global --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic sales-per-dept --partitions 3 --replication-factor 1
```

---

## 2. Как запустить демо

```bash
cd kafka-5
mvn compile exec:java
```

или:

```bash
./run-demo.sh
```

---

## 3. Что ожидать в консоли

Примеры:

- `[KTABLE] Chapter 5.1: Update stream (changelog) — only latest value per key`
- `[CACHE] Chapter 5.2: cache.max.bytes.buffering = 10MB → suppressed updates`
- `[AGG] Chapter 5.3: Aggregated total sales for department=electronics → 12450.75`
- `[WINDOW] Chapter 5.3: Tumbling window (30 seconds) count`
- `[JOIN] Chapter 5.3.3: KStream-KTable join completed`
- `[GLOBAL] Chapter 5.4: GlobalKTable lookup completed`
- `[QUERY] Chapter 5.5: Queryable state lookup → department=electronics`

Вы увидите:
1. Разницу между event stream (`KStream`) и update stream/changelog (`KTable`).
2. Aggregation `groupBy + aggregate` в `KTable<String, Double>`.
3. Windowed aggregations (tumbling, hopping, session).
4. Join `KStream-KTable` и lookup через `GlobalKTable`.
5. Базовый queryable state через `streams.store(...)`.

---

## 4. Как это связано с главой 5

- **Streams ↔ Tables duality:** `purchases` как event stream, `sales-per-dept` как update/changelog stream.
- **Record updates + KTable config:** настроены `cache.max.bytes.buffering` и `commit.interval.ms`, что влияет на частоту промежуточных обновлений.
- **Aggregations:** `groupBy + aggregate` считает общие продажи по department.
- **Windowing operations:** добавлены Tumbling, Hopping и Session windows.
- **KStream-KTable joins:** purchase обогащается данными департамента из KTable.
- **GlobalKTables:** отдельный lookup join для локального доступа на каждом instance.
- **Queryable state:** чтение aggregate state store по ключу department без внешней БД.
