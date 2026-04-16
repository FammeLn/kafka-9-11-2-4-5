package com.example.kafkapipeline;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * RU: Централизованная конфигурация пайплайна.
 * EN: Centralized pipeline configuration.
 *
 * RU: Вынесение настроек в отдельный класс демонстрирует "coupling and agility":
 * компоненты слабо связаны и легче изменяются независимо (например, топики/брокер).
 * EN: Keeping settings in one place demonstrates "coupling and agility":
 * components stay loosely coupled and can evolve independently.
 */
public final class PipelineConfig {
    public static final String BOOTSTRAP_SERVERS = "localhost:9092";
    public static final String INPUT_TOPIC = "click-events";
    public static final String OUTPUT_TOPIC = "click-events-processed";
    public static final String DLQ_TOPIC = "click-events-dlq";
    public static final String CONSUMER_GROUP = "pipeline-group";
    public static final int MESSAGE_COUNT = 25;
    public static final boolean WRITE_TO_OUTPUT_TOPIC = true;

    private PipelineConfig() {
    }

    public static Properties producerProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // RU: Надежность (Reliability): leader + все ISR подтверждают запись.
        // EN: Reliability: require acknowledgment from leader and all in-sync replicas.
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // RU: Повторы при временных сбоях сети/брокера.
        // EN: Retries improve resilience for transient failures.
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        // RU: Идемпотентность защищает от дублей при retry.
        // EN: Idempotence avoids duplicate writes during retries.
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // RU: Сжатие для лучшего throughput при больших потоках данных.
        // EN: Compression improves throughput and network efficiency.
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        return props;
    }

    public static Properties consumerProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP);

        // RU: Ручной commit нужен для контроля reliability на этапе sink/transform.
        // EN: Manual commit gives precise reliability control after transform/sink succeeds.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // RU: Для демо читаем с начала, чтобы было видно весь поток.
        // EN: Start from earliest so the demo always consumes full history.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }
}
