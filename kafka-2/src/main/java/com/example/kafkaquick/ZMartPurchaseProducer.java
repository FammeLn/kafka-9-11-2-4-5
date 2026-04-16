package com.example.kafkaquick;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.List;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

/**
 * RU: Producer имитирует кассовые терминалы ZMart.
 * EN: Producer simulates ZMart POS terminals.
 *
 * RU: Демонстрирует части главы 2:
 * - Kafka as transaction data hub (все транзакции в один topic);
 * - Sending messages with properties/key/partition/timestamp;
 * - key=department + custom partitioner.
 * EN: Demonstrates chapter 2 concepts:
 * - Kafka as a transaction data hub;
 * - Sending messages with properties/key/partition/timestamp;
 * - key=department + custom partitioner.
 */
public class ZMartPurchaseProducer implements Runnable {
    private static final List<String> DEPARTMENTS = List.of("electronics", "cafe", "general");
    private static final List<String> ELECTRONICS_ITEMS = List.of("headphones", "laptop", "smartphone", "ssd");
    private static final List<String> CAFE_ITEMS = List.of("coffee", "sandwich", "tea", "cake");
    private static final List<String> GENERAL_ITEMS = List.of("soap", "notebook", "shampoo", "detergent");

    private final int messageCount;
    private final Random random = ThreadLocalRandom.current();

    public ZMartPurchaseProducer(int messageCount) {
        this.messageCount = messageCount;
    }

    @Override
    public void run() {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(KafkaQuickConfig.producerProperties())) {
            for (int i = 1; i <= messageCount; i++) {
                Purchase purchase = randomPurchase(i);
                String key = purchase.getDepartment();
                String value = PurchaseJson.toJson(purchase);

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        KafkaQuickConfig.TOPIC,
                        null,
                        purchase.getTimestamp(),
                        key,
                        value
                );

                try {
                    RecordMetadata metadata = producer.send(record).get();
                    System.out.printf(
                            "[PRODUCER] ✅ Chapter 2.4: Sending message with custom partitioner → department=%s → partition=%d, offset=%d, timestamp=%d%n",
                            key,
                            metadata.partition(),
                            metadata.offset(),
                            purchase.getTimestamp()
                    );
                } catch (Exception sendError) {
                    System.err.printf("[PRODUCER] ❌ Failed to send purchase event #%d: %s%n", i, sendError.getMessage());
                }

                sleepVarying();
            }
            producer.flush();
            System.out.println("[PRODUCER] 🏁 Completed: 30 ZMart purchase events sent.");
        } catch (Exception e) {
            System.err.printf("[PRODUCER] ❌ Producer fatal error: %s%n", e.getMessage());
        }
    }

    private Purchase randomPurchase(int sequence) {
        String department = DEPARTMENTS.get(random.nextInt(DEPARTMENTS.size()));
        String item = switch (department) {
            case "electronics" -> ELECTRONICS_ITEMS.get(random.nextInt(ELECTRONICS_ITEMS.size()));
            case "cafe" -> CAFE_ITEMS.get(random.nextInt(CAFE_ITEMS.size()));
            default -> GENERAL_ITEMS.get(random.nextInt(GENERAL_ITEMS.size()));
        };

        double amount = Math.round((2 + random.nextDouble() * 998) * 100.0) / 100.0;
        String customerId = "cust-" + (1000 + random.nextInt(9000));
        String storeId = "store-" + ((sequence % 4) + 1);
        long timestamp = System.currentTimeMillis();
        return new Purchase(customerId, item, department, amount, storeId, timestamp);
    }

    private void sleepVarying() {
        try {
            long delay = 180L + random.nextInt(320);
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
