package com.example.kafkastreamsstate;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * RU: Главный класс демо главы 4 "Streams and state".
 * EN: Main class for Chapter 4 "Streams and state" demo.
 *
 * RU: Здесь мы:
 * - строим topology;
 * - запускаем Kafka Streams;
 * - отправляем демо-события;
 * - корректно останавливаем приложение через shutdown hook.
 * EN: Here we:
 * - build topology;
 * - start Kafka Streams;
 * - publish demo events;
 * - shut down gracefully with a shutdown hook.
 */
public class KafkaStreamsStateDemo {
    public static void main(String[] args) {
        Topology topology = StreamsTopologyFactory.buildTopology();

        System.out.println("==========================================================");
        System.out.println(" KafkaStreamsStateDemo-Chapter4 | Streams and state");
        System.out.println("==========================================================");
        System.out.println("[MAIN] Topology:");
        System.out.println(topology.describe());
        System.out.println("[MAIN] Chapter 4.1: Thinking of events → purchases are events, rewards are state.");

        KafkaStreams streams = new KafkaStreams(topology, Chapter4Config.streamProperties());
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
            System.out.println("[MAIN] Chapter 4.3: Data locality + fault tolerance via local store and changelog.");

            Thread producerThread = new Thread(new DemoDataProducer(Chapter4Config.DEMO_PURCHASE_COUNT), "demo-data-producer-thread");
            producerThread.start();
            producerThread.join();

            // RU: Даём стримам время допроцессить очередь после публикации данных.
            // EN: Allow streams to finish processing after demo data publication.
            Thread.sleep(5000);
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
}
