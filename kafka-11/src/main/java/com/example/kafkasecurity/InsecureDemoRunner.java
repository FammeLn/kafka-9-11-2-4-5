package com.example.kafkasecurity;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * RU: Базовый небезопасный режим (для сравнения с secure).
 * EN: Baseline insecure mode (for comparison with secure mode).
 *
 * RU: Это специально "неправильная" модель для главы 11:
 * без SSL, без SASL, без контроля identity на уровне клиентов.
 * EN: This is intentionally "unsafe" for Chapter 11:
 * no SSL, no SASL, no client-level identity controls.
 */
public class InsecureDemoRunner {
    private final SecurityDemoConfig config;

    public InsecureDemoRunner(SecurityDemoConfig config) {
        this.config = config;
    }

    public void run() {
        System.out.println("[INSECURE] ⚠️ Locking Down Kafka: этот режим небезопасен и только для сравнения.");
        System.out.println("[INSECURE] ⚠️ Security protocols disabled: no SSL, no SASL, weak identity guarantees.");

        CountDownLatch consumerReady = new CountDownLatch(1);
        Thread consumerThread = new Thread(
                () -> runInsecureConsumer(consumerReady),
                "insecure-consumer-thread"
        );
        consumerThread.start();

        try {
            consumerReady.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        runInsecureProducer();

        try {
            consumerThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void runInsecureProducer() {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                KafkaSecurityPropertiesFactory.insecureProducer(config, "insecure-producer"))
        ) {
            for (int i = 1; i <= config.insecureMessageCount(); i++) {
                String payload = "{\"mode\":\"insecure\",\"sequence\":" + i + "}";
                producer.send(new ProducerRecord<>(config.allowedTopic(), "insecure-key", payload)).get();
                System.out.printf("[INSECURE] 📤 Produced message #%d to topic \"%s\"%n", i, config.allowedTopic());
                Thread.sleep(250);
            }
        } catch (Exception e) {
            System.err.printf("[INSECURE] ❌ Unexpected error in insecure producer: %s%n", e.getMessage());
        }
    }

    private void runInsecureConsumer(CountDownLatch consumerReady) {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                KafkaSecurityPropertiesFactory.insecureConsumer(config, "insecure-consumer"))
        ) {
            consumer.subscribe(List.of(config.allowedTopic()));
            consumerReady.countDown();
            long deadline = System.currentTimeMillis() + 15_000;
            int received = 0;

            while (received < config.insecureMessageCount() && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    received++;
                    System.out.printf("[INSECURE] 📥 Consumed message #%d: %s%n", received, record.value());
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (Exception e) {
            System.err.printf("[INSECURE] ❌ Unexpected error in insecure consumer: %s%n", e.getMessage());
        } finally {
            consumerReady.countDown();
        }
    }
}
