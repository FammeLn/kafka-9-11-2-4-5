# KafkaStreamsStateDemo-Chapter4

Учебный Maven-проект (Java 17+) для демонстрации главы 4  
**«Streams and state»** из книги **Kafka Streams in Action**.

## Быстрый запуск скриптом

```bash
cd kafka-4
chmod +x run-demo.sh
./run-demo.sh
```

Скрипт автоматически:
1. Поднимает Kafka 3.8.0 (Docker, KRaft).
2. Создаёт топики `purchases`, `customers`, `rewards`.
3. Запускает `mvn compile exec:java`.
4. Удаляет контейнер после завершения.

---

## 1. Запуск Kafka + создание топиков (вручную)

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic purchases --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic customers --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic rewards --partitions 3 --replication-factor 1
```

---

## 2. Как запустить демо

```bash
cd kafka-4
mvn compile exec:java
```

Или:

```bash
./run-demo.sh
```

---

## 3. Что ожидать в консоли и в state store

Примеры логов:

- `[STATE] Chapter 4.2: Stateful operation — updated RewardAccumulator for customer user123`
- `[STORE] Chapter 4.3: Using state store for previously seen data → rewards = 450`
- `[JOIN] Chapter 4.4: Joining streams for added insight → enriched purchase`
- `[TIMESTAMP] Chapter 4.5: Purchase event-time extracted from payload timestamp`

Что происходит:

1. В поток `customers` отправляются справочные данные клиентов.
2. В поток `purchases` отправляются покупки ZMart.
3. Потоки join'ятся по `customerId`.
4. `ValueTransformer` обновляет локальный state store (`KeyValueStore`) с накопленными наградами.
5. Обновлённые `RewardAccumulator` публикуются в sink-топик `rewards`.

State store:

- Имя store: `reward-store`.
- Тип: persistent `KeyValueStore`.
- Данные локальны для task (data locality), а для восстановления используется changelog.

---

## 4. Как это связано с главой 4

- **Thinking of events (events vs state):** покупки — это события, `RewardAccumulator` — материализованное состояние.
- **Applying stateful operations:** `transformValues` обновляет состояние при каждом событии покупки.
- **Using state stores:** store хранит «previously seen data» (накопленные баллы клиента).
- **Data locality:** обработка идёт рядом с локальным state store конкретного stream task.
- **Failure recovery / fault tolerance:** persistent state store + changelog-topic позволяют восстановить состояние.
- **Joining streams for added insight:** join `purchases` + `customers` даёт обогащённое событие.
- **Timestamps in Kafka Streams:** используется `PurchaseTimestampExtractor` (event-time) и `WallclockTimestampExtractor` для customer stream.

