package com.example.kafkapipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Producer-часть демо пайплайна.
 *
 * Здесь показываем:
 * - Timeliness: измеряем latency каждой отправки.
 * - Throughput: snappy compression + varying send intervals.
 * - Data formats: JSON-событие со schemaVersion.
 */
public class DemoClickProducer implements Runnable {
    private static final List<String> PAGES = List.of("/home", "/pricing", "/docs", "/checkout", "/blog");

    private final String topic;
    private final int messageCount;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Random random = ThreadLocalRandom.current();

    public DemoClickProducer(String topic, int messageCount) {
        this.topic = topic;
        this.messageCount = messageCount;
    }

    @Override
    public void run() {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(PipelineConfig.producerProperties())) {
            for (int i = 1; i <= messageCount; i++) {
                String key = "user-" + ((i % 6) + 1);
                String payload = createPayload(i);

                long startedAtNanos = System.nanoTime();
                try {
                    RecordMetadata metadata = producer.send(new ProducerRecord<>(topic, key, payload)).get();
                    long latencyMs = (System.nanoTime() - startedAtNanos) / 1_000_000;
                    System.out.printf(
                            "[PRODUCER] ✅ Timeliness: сообщение отправлено за %d мс (partition=%d, offset=%d)%n",
                            latencyMs, metadata.partition(), metadata.offset()
                    );
                    System.out.println("[PRODUCER] 📈 Throughput hint: snappy-compressed message delivered.");
                } catch (Exception sendEx) {
                    System.err.printf("[PRODUCER] ❌ Reliability: ошибка отправки сообщения #%d: %s%n", i, sendEx.getMessage());
                }

                sleepWithVaryingRate(i);
            }
            System.out.println("[PRODUCER] 🏁 Завершено: тестовые сообщения отправлены.");
        } catch (Exception e) {
            System.err.printf("[PRODUCER] ❌ Producer stopped due to unrecoverable error: %s%n", e.getMessage());
        }
    }

    private String createPayload(int index) {
        // Специально вставляем один "битый" payload для демонстрации failure handling в consumer.
        if (index == 13) {
            return "MALFORMED_EVENT_FOR_DLQ_DEMO";
        }

        ObjectNode event = mapper.createObjectNode();
        event.put("eventId", UUID.randomUUID().toString());
        event.put("eventType", "CLICK");
        event.put("userId", "user-" + ((index % 6) + 1));
        event.put("page", PAGES.get(random.nextInt(PAGES.size())));
        event.put("eventTime", Instant.now().toString());
        event.put("source", "web-demo");
        event.put("schemaVersion", 1);
        event.put("sequence", index);
        return event.toString();
    }

    private void sleepWithVaryingRate(int index) {
        // Varying throughput: средний интервал около 500 мс, но с "burst"-паттерном.
        long delayMs = (index % 5 == 0)
                ? 120L
                : 350L + random.nextInt(401); // 350..750 ms

        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
        }
    }
}
