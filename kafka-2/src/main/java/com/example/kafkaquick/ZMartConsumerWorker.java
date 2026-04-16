package com.example.kafkaquick;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * RU: Consumer worker для демонстрации главы 2:
 * - чтение сообщений из log;
 * - offsets и manual commit;
 * - consumer groups и rebalance.
 * EN: Chapter 2 consumer worker:
 * - reading from log;
 * - offsets with manual commit;
 * - consumer groups and rebalance.
 */
public class ZMartConsumerWorker implements Runnable {
    private final String consumerName;
    private final int expectedTotalMessages;
    private final AtomicInteger globalConsumedCounter;
    private final AtomicBoolean producerCompleted;
    private final CountDownLatch readyLatch;

    public ZMartConsumerWorker(
            String consumerName,
            int expectedTotalMessages,
            AtomicInteger globalConsumedCounter,
            AtomicBoolean producerCompleted,
            CountDownLatch readyLatch
    ) {
        this.consumerName = consumerName;
        this.expectedTotalMessages = expectedTotalMessages;
        this.globalConsumedCounter = globalConsumedCounter;
        this.producerCompleted = producerCompleted;
        this.readyLatch = readyLatch;
    }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                KafkaQuickConfig.consumerProperties(consumerName))
        ) {
            consumer.subscribe(List.of(KafkaQuickConfig.TOPIC), new Chapter2RebalanceListener(consumerName));
            readyLatch.countDown();

            int idlePolls = 0;
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    idlePolls++;
                    if (producerCompleted.get()
                            && globalConsumedCounter.get() >= expectedTotalMessages
                            && idlePolls >= 5) {
                        break;
                    }
                    continue;
                }

                idlePolls = 0;
                long highestOffsetInBatch = -1L;
                for (ConsumerRecord<String, String> record : records) {
                    int consumed = globalConsumedCounter.incrementAndGet();
                    highestOffsetInBatch = Math.max(highestOffsetInBatch, record.offset());

                    System.out.printf(
                            "[CONSUMER-%s] 📥 Chapter 2.5: Reading messages → partition=%d, offset=%d, key=%s, value=%s, totalConsumed=%d%n",
                            consumerName,
                            record.partition(),
                            record.offset(),
                            record.key(),
                            record.value(),
                            consumed
                    );
                }

                consumer.commitSync();
                if (highestOffsetInBatch >= 0) {
                    System.out.printf(
                            "[CONSUMER-%s] 🔄 Chapter 2.5: Managing offsets → committed offset %d%n",
                            consumerName,
                            highestOffsetInBatch
                    );
                }
            }
        } catch (Exception e) {
            System.err.printf("[CONSUMER-%s] ❌ Consumer error: %s%n", consumerName, e.getMessage());
        } finally {
            readyLatch.countDown();
        }
    }

    private static final class Chapter2RebalanceListener implements ConsumerRebalanceListener {
        private final String consumerName;

        private Chapter2RebalanceListener(String consumerName) {
            this.consumerName = consumerName;
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            System.out.printf(
                    "[REBALANCE][%s] Chapter 2.5: Rebalancing occurred — partitions revoked: %s%n",
                    consumerName,
                    format(partitions)
            );
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            System.out.printf(
                    "[REBALANCE][%s] Chapter 2.5: Rebalancing occurred — new partitions assigned: %s%n",
                    consumerName,
                    format(partitions)
            );
        }

        private String format(Collection<TopicPartition> partitions) {
            if (partitions.isEmpty()) {
                return "[]";
            }
            return partitions.stream()
                    .map(tp -> tp.topic() + "-" + tp.partition())
                    .collect(Collectors.joining(", ", "[", "]"));
        }
    }

    public static void awaitLatch(CountDownLatch latch, long seconds) {
        try {
            latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
