package com.example.kafkastreamsktable;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;

import java.util.Properties;

/**
 * RU: Центральная конфигурация демо главы 5.
 * EN: Central configuration for Chapter 5 demo.
 */
public final class Chapter5Config {
    public static final String APPLICATION_ID = "kafka-streams-ktable-demo-ch5";
    public static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static final String PURCHASES_TOPIC = "purchases";
    public static final String DEPARTMENTS_TOPIC = "departments";
    public static final String DEPARTMENTS_GLOBAL_TOPIC = "departments-global";
    public static final String SALES_PER_DEPT_TOPIC = "sales-per-dept";

    public static final String SALES_STORE = "sales-by-department-store";
    public static final String TUMBLING_STORE = "tumbling-sales-count-store";
    public static final String HOPPING_STORE = "hopping-sales-count-store";
    public static final String SESSION_STORE = "session-sales-count-store";

    public static final int PURCHASE_EVENTS = 36;

    private Chapter5Config() {
    }

    public static Properties streamProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());

        // RU: Chapter 5.2 — KTable buffering/caching behavior.
        // EN: Chapter 5.2 — KTable buffering/caching behavior.
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 10 * 1024 * 1024L); // 10MB
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);

        // RU: Для устойчивости и детерминизма state updates.
        // EN: For resilience and deterministic state updates.
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        return props;
    }
}
