package com.example.kafkastreamsstate.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * RU: Универсальный JSON Serde для POJO.
 * EN: Generic JSON serde for POJOs.
 */
public class JsonSerde<T> implements Serde<T> {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Class<T> type;

    public JsonSerde(Class<T> type) {
        this.type = type;
    }

    @Override
    public Serializer<T> serializer() {
        return new Serializer<>() {
            @Override
            public void configure(Map<String, ?> configs, boolean isKey) {
                // no-op
            }

            @Override
            public byte[] serialize(String topic, T data) {
                if (data == null) {
                    return null;
                }
                try {
                    return mapper.writeValueAsBytes(data);
                } catch (Exception e) {
                    throw new IllegalStateException("Failed to serialize JSON for type " + type.getSimpleName(), e);
                }
            }

            @Override
            public void close() {
                // no-op
            }
        };
    }

    @Override
    public Deserializer<T> deserializer() {
        return new Deserializer<>() {
            @Override
            public void configure(Map<String, ?> configs, boolean isKey) {
                // no-op
            }

            @Override
            public T deserialize(String topic, byte[] data) {
                if (data == null) {
                    return null;
                }
                try {
                    return mapper.readValue(data, type);
                } catch (Exception e) {
                    throw new IllegalStateException("Failed to deserialize JSON for type " + type.getSimpleName(), e);
                }
            }

            @Override
            public void close() {
                // no-op
            }
        };
    }
}
