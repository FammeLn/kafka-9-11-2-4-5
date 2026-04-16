package com.example.kafkastreamsktable;

import com.example.kafkastreamsktable.model.DepartmentInfo;
import com.example.kafkastreamsktable.model.Purchase;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

/**
 * RU: Генератор демо-событий для purchases и departments.
 * EN: Demo event generator for purchases and departments.
 */
public class DemoDataProducer implements Runnable {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final List<DepartmentInfo> DEPARTMENTS = List.of(
            new DepartmentInfo("electronics", "Marta Quinn", "North", 1.35),
            new DepartmentInfo("cafe", "Leo Jackson", "Central", 1.10),
            new DepartmentInfo("general", "Nora Patel", "South", 1.05)
    );
    private static final List<String> ELECTRONICS_ITEMS = List.of("laptop", "console", "monitor", "headphones");
    private static final List<String> CAFE_ITEMS = List.of("coffee", "tea", "sandwich", "cake");
    private static final List<String> GENERAL_ITEMS = List.of("detergent", "soap", "notebook", "toothpaste");

    private final int purchaseEvents;
    private final Random random = ThreadLocalRandom.current();

    public DemoDataProducer(int purchaseEvents) {
        this.purchaseEvents = purchaseEvents;
    }

    @Override
    public void run() {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProperties())) {
            publishDepartments(producer);
            Thread.sleep(1000);
            publishPurchases(producer);
            producer.flush();
            System.out.println("[DEMO-DATA] ✅ Published departments + purchases.");
        } catch (Exception e) {
            System.err.printf("[DEMO-DATA] ❌ Failed to publish demo events: %s%n", e.getMessage());
        }
    }

    private void publishDepartments(KafkaProducer<String, String> producer) {
        for (DepartmentInfo info : DEPARTMENTS) {
            try {
                String json = MAPPER.writeValueAsString(info);
                producer.send(new ProducerRecord<>(Chapter5Config.DEPARTMENTS_TOPIC, info.getDepartment(), json)).get();
                producer.send(new ProducerRecord<>(Chapter5Config.DEPARTMENTS_GLOBAL_TOPIC, info.getDepartment(), json)).get();
                System.out.printf("[DEMO-DATA] 🏬 Department update published: %s%n", info);
            } catch (Exception e) {
                System.err.printf("[DEMO-DATA] ❌ Failed to publish department %s: %s%n", info.getDepartment(), e.getMessage());
            }
        }
    }

    private void publishPurchases(KafkaProducer<String, String> producer) {
        for (int i = 0; i < purchaseEvents; i++) {
            String department = DEPARTMENTS.get(random.nextInt(DEPARTMENTS.size())).getDepartment();
            Purchase purchase = buildPurchase(department, i);

            try {
                String json = MAPPER.writeValueAsString(purchase);
                producer.send(new ProducerRecord<>(
                        Chapter5Config.PURCHASES_TOPIC,
                        null,
                        purchase.getTimestamp(),
                        purchase.getCustomerId(),
                        json
                )).get();
                System.out.printf(
                        "[DEMO-DATA] 🧾 Purchase event published: dept=%s, amount=%.2f, customer=%s%n",
                        purchase.getDepartment(),
                        purchase.getAmount(),
                        purchase.getCustomerId()
                );
                Thread.sleep(150 + random.nextInt(220));
            } catch (Exception e) {
                System.err.printf("[DEMO-DATA] ❌ Failed to publish purchase event: %s%n", e.getMessage());
            }
        }
    }

    private Purchase buildPurchase(String department, int index) {
        String item = switch (department) {
            case "electronics" -> ELECTRONICS_ITEMS.get(random.nextInt(ELECTRONICS_ITEMS.size()));
            case "cafe" -> CAFE_ITEMS.get(random.nextInt(CAFE_ITEMS.size()));
            default -> GENERAL_ITEMS.get(random.nextInt(GENERAL_ITEMS.size()));
        };

        double amount = Math.round((5 + random.nextDouble() * 995) * 100.0) / 100.0;
        return new Purchase(
                "user" + (100 + random.nextInt(12)),
                item,
                department,
                amount,
                "store-" + ((index % 4) + 1),
                System.currentTimeMillis()
        );
    }

    private Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Chapter5Config.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return props;
    }
}
