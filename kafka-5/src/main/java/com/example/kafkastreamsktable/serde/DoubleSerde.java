package com.example.kafkastreamsktable.serde;

import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.nio.ByteBuffer;
import java.util.Map;

/**
 * RU: Кастомный Serde для Double.
 * EN: Custom serde for Double.
 */
public class DoubleSerde implements Serde<Double> {
    @Override
    public Serializer<Double> serializer() {
        return new Serializer<>() {
            @Override
            public void configure(Map<String, ?> configs, boolean isKey) {
                // no-op
            }

            @Override
            public byte[] serialize(String topic, Double data) {
                if (data == null) {
                    return null;
                }
                return ByteBuffer.allocate(Double.BYTES).putDouble(data).array();
            }

            @Override
            public void close() {
                // no-op
            }
        };
    }

    @Override
    public Deserializer<Double> deserializer() {
        return new Deserializer<>() {
            @Override
            public void configure(Map<String, ?> configs, boolean isKey) {
                // no-op
            }

            @Override
            public Double deserialize(String topic, byte[] data) {
                if (data == null || data.length != Double.BYTES) {
                    return null;
                }
                return ByteBuffer.wrap(data).getDouble();
            }

            @Override
            public void close() {
                // no-op
            }
        };
    }
}
