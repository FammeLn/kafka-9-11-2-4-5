package com.example.kafkastreamsktable;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * RU: Главный класс демо главы 5.
 * EN: Main class for Chapter 5 demo.
 */
public class KafkaStreamsKTableDemo {
    public static void main(String[] args) {
        Topology topology = StreamsTopologyFactory.buildTopology();
        Properties streamProps = Chapter5Config.streamProperties();

        System.out.println("==========================================================");
        System.out.println(" KafkaStreamsKTableDemo-Chapter5 | The KTable API");
        System.out.println("==========================================================");
        System.out.println("[MAIN] Topology:");
        System.out.println(topology.describe());
        System.out.printf(
                "[CACHE] Chapter 5.2: cache.max.bytes.buffering = %s bytes → intermediate KTable updates may be suppressed%n",
                streamProps.get("cache.max.bytes.buffering")
        );
        System.out.printf(
                "[CACHE] Chapter 5.2: commit.interval.ms = %s ms → controls flush frequency%n",
                streamProps.get("commit.interval.ms")
        );

        KafkaStreams streams = new KafkaStreams(topology, streamProps);
        CountDownLatch shutdownLatch = new CountDownLatch(1);

        streams.setStateListener((newState, oldState) ->
                System.out.printf("[MAIN] Streams state changed: %s -> %s%n", oldState, newState)
        );

        streams.setUncaughtExceptionHandler(exception -> {
            System.err.printf("[MAIN] ❌ Uncaught stream exception: %s%n", exception.getMessage());
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[MAIN] Shutdown hook triggered. Closing Kafka Streams...");
            streams.close(Duration.ofSeconds(10));
            shutdownLatch.countDown();
        }));

        try {
            streams.start();
            System.out.println("[MAIN] ✅ Kafka Streams started.");

            Thread producerThread = new Thread(new DemoDataProducer(Chapter5Config.PURCHASE_EVENTS), "demo-data-producer");
            producerThread.start();
            producerThread.join();

            Thread.sleep(5000);
            queryDepartmentSales(streams, "electronics");
            queryDepartmentSales(streams, "cafe");
            queryDepartmentSales(streams, "general");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("[MAIN] Interrupted while running demo.");
        } finally {
            streams.close(Duration.ofSeconds(10));
            shutdownLatch.countDown();
        }

        try {
            shutdownLatch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        System.out.println("[MAIN] ✅ Demo finished.");
    }

    private static void queryDepartmentSales(KafkaStreams streams, String department) {
        for (int attempt = 1; attempt <= 10; attempt++) {
            try {
                ReadOnlyKeyValueStore<String, Double> store = streams.store(
                        StoreQueryParameters.fromNameAndType(
                                Chapter5Config.SALES_STORE,
                                QueryableStoreTypes.keyValueStore()
                        )
                );
                Double total = store.get(department);
                System.out.printf(
                        "[QUERY] Chapter 5.5: Queryable state lookup → department=%s, totalSales=%s%n",
                        department,
                        total == null ? "null" : String.format("%.2f", total)
                );
                return;
            } catch (Exception e) {
                if (attempt == 10) {
                    System.err.printf(
                            "[QUERY] ❌ Could not query state store for department=%s: %s%n",
                            department,
                            e.getMessage()
                    );
                    return;
                }
                sleepQuietly(500);
            }
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
