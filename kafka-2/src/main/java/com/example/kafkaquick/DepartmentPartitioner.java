package com.example.kafkaquick;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;

import java.util.Map;

/**
 * RU: Custom partitioner для главы 2:
 * группируем события по department (electronics/cafe/general), чтобы показать
 * как ключ и partitioning влияют на layout данных в Kafka-логе.
 * EN: Chapter 2 custom partitioner:
 * group events by department (electronics/cafe/general) to demonstrate
 * how key-based partitioning shapes data layout in the Kafka log.
 */
public class DepartmentPartitioner implements Partitioner {
    @Override
    public void configure(Map<String, ?> configs) {
        // no-op
    }

    @Override
    public int partition(
            String topic,
            Object key,
            byte[] keyBytes,
            Object value,
            byte[] valueBytes,
            Cluster cluster
    ) {
        int partitions = cluster.partitionsForTopic(topic).size();
        if (partitions <= 0) {
            return 0;
        }

        String department = key == null ? "general" : key.toString().toLowerCase();
        int preferredPartition = switch (department) {
            case "electronics" -> 0;
            case "cafe" -> 1;
            case "general" -> 2;
            default -> Math.abs(department.hashCode());
        };
        return Math.floorMod(preferredPartition, partitions);
    }

    @Override
    public void close() {
        // no-op
    }
}
