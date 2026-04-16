package com.example.kafkastreamsstate.timestamp;

import com.example.kafkastreamsstate.model.Purchase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * RU: Custom TimestampExtractor для purchase stream.
 * EN: Custom timestamp extractor for the purchase stream.
 *
 * RU: Это демонстрация главы 4 по event-time:
 * используем timestamp из payload Purchase, а не только broker-time.
 * EN: Chapter 4 event-time demonstration:
 * use Purchase payload timestamp instead of broker-time only.
 */
public class PurchaseTimestampExtractor implements TimestampExtractor {
    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        Object value = record.value();
        if (value instanceof Purchase purchase && purchase.getTimestamp() > 0) {
            System.out.printf(
                    "[TIMESTAMP] Chapter 4.5: Purchase event-time extracted from payload timestamp=%d%n",
                    purchase.getTimestamp()
            );
            return purchase.getTimestamp();
        }

        if (partitionTime > 0) {
            return partitionTime;
        }
        return System.currentTimeMillis();
    }
}
