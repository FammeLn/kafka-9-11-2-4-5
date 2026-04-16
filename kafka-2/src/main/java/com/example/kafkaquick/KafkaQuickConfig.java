package com.example.kafkaquick;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * RU: Центральная конфигурация демо.
 * EN: Central demo configuration.
 */
public final class KafkaQuickConfig {
    public static final String BOOTSTRAP_SERVERS = "localhost:9092";
    public static final String TOPIC = "zmart-purchases";
    public static final String CONSUMER_GROUP_ID = "zmart-sales-consumers";
    public static final int MESSAGE_COUNT = 30;

    private KafkaQuickConfig() {
    }

    public static Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // RU: Глава 2, partitioning by key + custom partitioner.
        // EN: Chapter 2, partitioning by key + custom partitioner.
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, DepartmentPartitioner.class.getName());
        return props;
    }

    public static Properties consumerProperties(String clientId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP_ID);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // RU: Глава 2.5 — manual commit для прозрачного контроля offsets.
        // EN: Chapter 2.5 — manual commit for explicit offset control.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5);
        return props;
    }
}
