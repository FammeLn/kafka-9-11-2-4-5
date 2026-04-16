# KafkaQuickDemo-Chapter2

Учебный Maven-проект (Java 17+) для практической демонстрации главы 2  
**«Kafka quickly»** из книги **Kafka Streams in Action (William P. Bejeck Jr.)**.

## Быстрый запуск скриптом

```bash
cd kafka-2
chmod +x run-demo.sh
./run-demo.sh
```

Скрипт:
- поднимает локальный Kafka 3.8.0 в Docker;
- создаёт топик `zmart-purchases` (3 partitions);
- запускает `mvn compile exec:java`;
- удаляет контейнер после завершения.

---

## 1. Запуск Kafka + создание топика `zmart-purchases` (вручную)

Если Kafka уже есть локально:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic zmart-purchases --partitions 3 --replication-factor 1
```

---

## 2. Как запустить демо

```bash
cd kafka-2
mvn compile exec:java
```

Или через скрипт:

```bash
./run-demo.sh
```

---

## 3. Что ожидать в консоли

Примеры:

- `[PRODUCER] ✅ Chapter 2.4: Sending message with custom partitioner → department=electronics → partition=1`
- `[CONSUMER-consumer-1] 🔄 Chapter 2.5: Managing offsets → committed offset 15`
- `[REBALANCE][consumer-2] Chapter 2.5: Rebalancing occurred — new partitions assigned: [zmart-purchases-1]`

Также увидите:
- `partition`, `offset`, `key`, `value` для каждого сообщения;
- запуск двух consumer'ов в одной группе и события rebalance.

---

## 4. Как это связано с главой 2

- **The data problem (ZMart original platform)**: демо имитирует разрозненные POS-события из разных отделов.
- **Kafka sales transaction data hub**: топик `zmart-purchases` выступает единым data hub для транзакций.
- **Kafka architecture (broker + log + partitions)**: данные читаются как append-only лог из нескольких партиций.
- **Partitions group data by key**: key = `department`; одинаковые ключи направляются в устойчивые partition-группы.
- **Custom partitioner**: `DepartmentPartitioner` управляет размещением `electronics/cafe/general`.
- **Sending messages with producers**: в producer показаны properties, partition routing и message timestamp.
- **Reading messages with consumers**: consumer печатает offsets, выполняет manual commit и показывает consumer group behavior.
- **Rebalancing**: `ConsumerRebalanceListener` логирует revoke/assign событий при подключении второго consumer.
- **Как Kafka решает проблему ZMart**: вместо point-to-point интеграций данные централизованы, упорядочены и доступны нескольким потребителям независимо.

