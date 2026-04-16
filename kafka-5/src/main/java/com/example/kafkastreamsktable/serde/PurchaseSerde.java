package com.example.kafkastreamsktable.serde;

import com.example.kafkastreamsktable.model.Purchase;

/**
 * RU: Кастомный Serde для Purchase (требование главы/демо).
 * EN: Custom serde for Purchase (required by chapter/demo).
 */
public class PurchaseSerde extends JsonSerde<Purchase> {
    public PurchaseSerde() {
        super(Purchase.class);
    }
}
