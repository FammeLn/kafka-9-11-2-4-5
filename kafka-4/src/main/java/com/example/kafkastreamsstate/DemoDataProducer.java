package com.example.kafkastreamsstate;

import com.example.kafkastreamsstate.model.Customer;
import com.example.kafkastreamsstate.model.Purchase;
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
 * RU: Генератор демо-событий для customers и purchases.
 * EN: Demo data generator for customers and purchases streams.
 */
public class DemoDataProducer implements Runnable {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final List<Customer> CUSTOMERS = List.of(
            new Customer("user101", "Alice Carter", "gold"),
            new Customer("user102", "Bob Nguyen", "silver"),
            new Customer("user103", "Carlos Diaz", "standard"),
            new Customer("user104", "Diana Blake", "gold"),
            new Customer("user105", "Elena Rossi", "silver"),
            new Customer("user106", "Farah Khan", "standard")
    );

    private static final List<String> ELECTRONICS_ITEMS = List.of("laptop", "headphones", "tablet", "console");
    private static final List<String> CAFE_ITEMS = List.of("coffee", "salad", "cake", "sandwich");
    private static final List<String> GENERAL_ITEMS = List.of("notebook", "detergent", "soap", "toothpaste");
    private static final List<String> DEPARTMENTS = List.of("electronics", "cafe", "general");

    private final Random random = ThreadLocalRandom.current();
    private final int purchaseCount;

    public DemoDataProducer(int purchaseCount) {
        this.purchaseCount = purchaseCount;
    }

    @Override
    public void run() {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProperties())) {
            publishCustomers(producer);
            Thread.sleep(1000);
            publishPurchases(producer);
            producer.flush();
            System.out.println("[DEMO-DATA] ✅ Sent customer and purchase events.");
        } catch (Exception e) {
            System.err.printf("[DEMO-DATA] ❌ Failed to publish demo data: %s%n", e.getMessage());
        }
    }

    private void publishCustomers(KafkaProducer<String, String> producer) {
        for (Customer customer : CUSTOMERS) {
            try {
                String value = MAPPER.writeValueAsString(customer);
                producer.send(new ProducerRecord<>(Chapter4Config.CUSTOMERS_TOPIC, customer.getCustomerId(), value)).get();
                System.out.printf("[DEMO-DATA] 👤 Published customer profile: %s (%s)%n", customer.getCustomerId(), customer.getLoyaltyTier());
            } catch (Exception e) {
                System.err.printf("[DEMO-DATA] ❌ Failed to publish customer %s: %s%n", customer.getCustomerId(), e.getMessage());
            }
        }
    }

    private void publishPurchases(KafkaProducer<String, String> producer) {
        for (int i = 0; i < purchaseCount; i++) {
            Customer customer = CUSTOMERS.get(random.nextInt(CUSTOMERS.size()));
            Purchase purchase = randomPurchase(customer.getCustomerId(), i);
            try {
                String value = MAPPER.writeValueAsString(purchase);
                producer.send(new ProducerRecord<>(
                        Chapter4Config.PURCHASES_TOPIC,
                        null,
                        purchase.getTimestamp(),
                        purchase.getCustomerId(),
                        value
                )).get();
                System.out.printf(
                        "[DEMO-DATA] 🧾 Published purchase event (customer=%s, department=%s, amount=%.2f, ts=%d)%n",
                        purchase.getCustomerId(),
                        purchase.getDepartment(),
                        purchase.getAmount(),
                        purchase.getTimestamp()
                );
                Thread.sleep(180 + random.nextInt(220));
            } catch (Exception e) {
                System.err.printf("[DEMO-DATA] ❌ Failed to publish purchase for %s: %s%n", customer.getCustomerId(), e.getMessage());
            }
        }
    }

    private Purchase randomPurchase(String customerId, int index) {
        String department = DEPARTMENTS.get(random.nextInt(DEPARTMENTS.size()));
        String item = switch (department) {
            case "electronics" -> ELECTRONICS_ITEMS.get(random.nextInt(ELECTRONICS_ITEMS.size()));
            case "cafe" -> CAFE_ITEMS.get(random.nextInt(CAFE_ITEMS.size()));
            default -> GENERAL_ITEMS.get(random.nextInt(GENERAL_ITEMS.size()));
        };

        double amount = Math.round((5.0 + random.nextDouble() * 995.0) * 100.0) / 100.0;
        String storeId = "store-" + ((index % 4) + 1);
        long timestamp = System.currentTimeMillis() - random.nextInt(2000);
        return new Purchase(customerId, item, department, amount, storeId, timestamp);
    }

    private Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Chapter4Config.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        return props;
    }
}
