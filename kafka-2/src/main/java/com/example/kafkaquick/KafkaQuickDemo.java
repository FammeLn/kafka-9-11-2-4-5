package com.example.kafkaquick;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * RU: Главный класс для Chapter 2 demo.
 * EN: Main class for the Chapter 2 demo.
 *
 * RU: Потоковая схема:
 * - consumer-1 стартует первым;
 * - producer публикует покупки;
 * - consumer-2 присоединяется позже и провоцирует rebalance.
 * EN: Streaming flow:
 * - consumer-1 starts first;
 * - producer publishes purchases;
 * - consumer-2 joins later and triggers rebalance.
 */
public class KafkaQuickDemo {
    public static void main(String[] args) {
        System.out.println("==========================================================");
        System.out.println(" KafkaQuickDemo-Chapter2 | Kafka quickly");
        System.out.println("==========================================================");
        System.out.println("[MAIN] Chapter 2.1: The data problem → ZMart has fragmented data sources.");
        System.out.println("[MAIN] Chapter 2.2: Kafka as a sales transaction data hub for all purchase events.");
        System.out.println("[MAIN] Chapter 2.3: Kafka architecture → broker + log + partitions.");

        AtomicInteger globalConsumed = new AtomicInteger(0);
        AtomicBoolean producerDone = new AtomicBoolean(false);

        CountDownLatch consumer1Ready = new CountDownLatch(1);
        CountDownLatch consumer2Ready = new CountDownLatch(1);

        Thread consumer1 = new Thread(
                new ZMartConsumerWorker(
                        "consumer-1",
                        KafkaQuickConfig.MESSAGE_COUNT,
                        globalConsumed,
                        producerDone,
                        consumer1Ready
                ),
                "consumer-1-thread"
        );

        Thread consumer2 = new Thread(
                new ZMartConsumerWorker(
                        "consumer-2",
                        KafkaQuickConfig.MESSAGE_COUNT,
                        globalConsumed,
                        producerDone,
                        consumer2Ready
                ),
                "consumer-2-thread"
        );

        Thread producer = new Thread(() -> {
            new ZMartPurchaseProducer(KafkaQuickConfig.MESSAGE_COUNT).run();
            producerDone.set(true);
        }, "producer-thread");

        consumer1.start();
        ZMartConsumerWorker.awaitLatch(consumer1Ready, 5);

        safeSleep(1200);
        producer.start();

        // RU: Имитируем масштабирование consumer group "на лету", чтобы увидеть rebalance.
        // EN: Simulate dynamic consumer group scaling to trigger rebalance.
        safeSleep(2500);
        consumer2.start();
        ZMartConsumerWorker.awaitLatch(consumer2Ready, 5);

        joinThread(producer);
        joinThread(consumer1);
        joinThread(consumer2);

        System.out.printf(
                "[MAIN] ✅ Chapter 2 result: Kafka centralized ZMart transactions. Total consumed=%d%n",
                globalConsumed.get()
        );
    }

    private static void joinThread(Thread thread) {
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void safeSleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
