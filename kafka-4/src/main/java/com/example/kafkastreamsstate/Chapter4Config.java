package com.example.kafkastreamsstate;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.processor.WallclockTimestampExtractor;

import java.util.Properties;

/**
 * RU: Центральная конфигурация приложения для главы 4.
 * EN: Central application configuration for Chapter 4.
 */
public final class Chapter4Config {
    public static final String APPLICATION_ID = "kafka-streams-state-demo-ch4";
    public static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static final String PURCHASES_TOPIC = "purchases";
    public static final String CUSTOMERS_TOPIC = "customers";
    public static final String REWARDS_TOPIC = "rewards";
    public static final String REWARD_STORE_NAME = "reward-store";

    public static final int DEMO_PURCHASE_COUNT = 24;

    private Chapter4Config() {
    }

    public static Properties streamProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, WallclockTimestampExtractor.class.getName());

        // RU: Повышаем устойчивость стрим-приложения (fault tolerance).
        // EN: Improve stream app resilience (fault tolerance).
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        return props;
    }
}
