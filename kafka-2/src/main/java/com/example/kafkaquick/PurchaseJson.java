package com.example.kafkaquick;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * RU: Утилита JSON-сериализации для Purchase (Jackson).
 * EN: Purchase JSON serialization utility (Jackson).
 */
public final class PurchaseJson {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private PurchaseJson() {
    }

    public static String toJson(Purchase purchase) {
        try {
            return MAPPER.writeValueAsString(purchase);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize Purchase to JSON", e);
        }
    }
}
