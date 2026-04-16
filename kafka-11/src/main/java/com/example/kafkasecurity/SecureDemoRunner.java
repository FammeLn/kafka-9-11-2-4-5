package com.example.kafkasecurity;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * RU: Secure-режим главы 11.
 * EN: Secure mode for Chapter 11.
 *
 * RU: Демонстрирует:
 * - SSL + SASL/PLAIN authentication;
 * - ACL authorization success/failure;
 * - шифрование транспорта;
 * - operational security notes (reauth and no-downtime updates).
 * EN: Demonstrates:
 * - SSL + SASL/PLAIN authentication;
 * - ACL authorization success/failure;
 * - transport encryption;
 * - operational security notes (reauth and no-downtime updates).
 */
public class SecureDemoRunner {
    private final SecurityDemoConfig config;

    public SecureDemoRunner(SecurityDemoConfig config) {
        this.config = config;
    }

    public void run() {
        try {
            config.validateSecureSettings();
        } catch (IllegalStateException missingConfig) {
            System.err.printf("[SECURE] ❌ Cannot run secure mode: %s%n", missingConfig.getMessage());
            return;
        }

        System.out.println("[SECURE] 🔒 Locking Down Kafka: enforcing SSL + SASL + ACL checks.");
        demonstrateAllowedPrincipalFlow();
        demonstrateDeniedProducerFlow();
        demonstrateDeniedConsumerFlow();
        printOperationalSecurityNotes();
    }

    private void demonstrateAllowedPrincipalFlow() {
        CountDownLatch consumerReady = new CountDownLatch(1);
        AtomicBoolean consumed = new AtomicBoolean(false);

        Thread secureConsumerThread = new Thread(() -> {
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                    KafkaSecurityPropertiesFactory.secureConsumer(
                            config,
                            "secure-consumer-allowed",
                            config.allowedUsername(),
                            config.allowedPassword()
                    ))
            ) {
                consumer.subscribe(List.of(config.allowedTopic()));
                consumerReady.countDown();

                long deadline = System.currentTimeMillis() + 12_000;
                while (System.currentTimeMillis() < deadline && !consumed.get()) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                    for (ConsumerRecord<String, String> record : records) {
                        consumed.set(true);
                        System.out.printf("[SECURE] 🛡️ Authorization: ACL разрешил consume из топика \"%s\"%n", config.allowedTopic());
                        System.out.printf("[SECURE] 📥 Secure consumer got: %s%n", record.value());
                    }
                    if (!records.isEmpty()) {
                        consumer.commitSync();
                    }
                }
            } catch (TopicAuthorizationException denied) {
                logAuthorizationDenied("consume", config.allowedTopic(), denied);
            } catch (AuthenticationException authFailed) {
                System.err.printf("[ERROR] ❌ Authentication failed for secure consumer: %s%n", authFailed.getMessage());
            } catch (Exception e) {
                System.err.printf("[ERROR] ❌ Secure consumer unexpected error: %s%n", e.getMessage());
            } finally {
                consumerReady.countDown();
            }
        }, "secure-allowed-consumer-thread");

        secureConsumerThread.start();
        await(consumerReady);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                KafkaSecurityPropertiesFactory.secureProducer(
                        config,
                        "secure-producer-allowed",
                        config.allowedUsername(),
                        config.allowedPassword()
                ))
        ) {
            String payload = "{\"mode\":\"secure\",\"event\":\"allowed-flow\",\"timestamp\":\"" + Instant.now() + "\"}";
            producer.send(new ProducerRecord<>(config.allowedTopic(), "allowed-key", payload)).get();
            System.out.printf(
                    "[SECURE] 🔐 Authentication: SSL + SASL/PLAIN успешно (producer principal=%s)%n",
                    config.allowedUsername()
            );
            System.out.printf(
                    "[SECURE] 🛡️ Authorization: ACL разрешил produce в топик \"%s\"%n",
                    config.allowedTopic()
            );
        } catch (TopicAuthorizationException denied) {
            logAuthorizationDenied("produce", config.allowedTopic(), denied);
        } catch (AuthenticationException authFailed) {
            System.err.printf("[ERROR] ❌ Authentication failed for secure producer: %s%n", authFailed.getMessage());
        } catch (Exception e) {
            Throwable root = rootCause(e);
            if (isAuthorizationProblem(root)) {
                logAuthorizationDenied("produce", config.allowedTopic(), root);
            } else {
                System.err.printf("[ERROR] ❌ Secure producer unexpected error: %s%n", root.getMessage());
            }
        }

        try {
            secureConsumerThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void demonstrateDeniedProducerFlow() {
        try (KafkaProducer<String, String> deniedProducer = new KafkaProducer<>(
                KafkaSecurityPropertiesFactory.secureProducer(
                        config,
                        "secure-producer-denied",
                        config.deniedUsername(),
                        config.deniedPassword()
                ))
        ) {
            deniedProducer.send(
                    new ProducerRecord<>(config.deniedTopic(), "denied-produce-key", "{\"mode\":\"secure\",\"attempt\":\"denied-produce\"}")
            ).get();
            System.out.printf(
                    "[SECURE] ⚠️ Unexpected: produce to \"%s\" succeeded for principal=%s. Check ACL setup.%n",
                    config.deniedTopic(),
                    config.deniedUsername()
            );
        } catch (Exception e) {
            Throwable root = rootCause(e);
            if (isAuthorizationProblem(root)) {
                logAuthorizationDenied("produce", config.deniedTopic(), root);
            } else if (root instanceof AuthenticationException authFailed) {
                System.err.printf("[ERROR] ❌ Authentication failed for denied producer principal: %s%n", authFailed.getMessage());
            } else {
                System.err.printf("[ERROR] ❌ Denied-producer scenario unexpected error: %s%n", root.getMessage());
            }
        }
    }

    private void demonstrateDeniedConsumerFlow() {
        try (KafkaConsumer<String, String> deniedConsumer = new KafkaConsumer<>(
                KafkaSecurityPropertiesFactory.secureConsumer(
                        config,
                        "secure-consumer-denied",
                        config.deniedUsername(),
                        config.deniedPassword()
                ))
        ) {
            deniedConsumer.subscribe(List.of(config.deniedTopic()));
            for (int i = 0; i < 4; i++) {
                deniedConsumer.poll(Duration.ofSeconds(1));
            }
            System.out.printf(
                    "[SECURE] ⚠️ Unexpected: consume from \"%s\" succeeded for principal=%s. Check ACL setup.%n",
                    config.deniedTopic(),
                    config.deniedUsername()
            );
        } catch (TopicAuthorizationException denied) {
            logAuthorizationDenied("consume", config.deniedTopic(), denied);
        } catch (Exception e) {
            Throwable root = rootCause(e);
            if (isAuthorizationProblem(root)) {
                logAuthorizationDenied("consume", config.deniedTopic(), root);
            } else if (root instanceof AuthenticationException authFailed) {
                System.err.printf("[ERROR] ❌ Authentication failed for denied consumer principal: %s%n", authFailed.getMessage());
            } else {
                System.err.printf("[ERROR] ❌ Denied-consumer scenario unexpected error: %s%n", root.getMessage());
            }
        }
    }

    private void printOperationalSecurityNotes() {
        // RU: Ниже operational-связка с главой 11.
        // EN: Operational notes below map directly to Chapter 11 guidance.
        System.out.println(
                "[SECURE] ♻️ Reauthentication: set broker-side connections.max.reauth.ms to force periodic auth renewal."
        );
        System.out.println(
                "[SECURE] 🔄 Security updates without downtime: rotate certs and ACLs incrementally across brokers."
        );
        System.out.println(
                "[SECURE] 🔐 Encryption: all secure traffic here is configured via security.protocol=SASL_SSL."
        );
    }

    private void logAuthorizationDenied(String action, String topic, Throwable error) {
        System.err.printf(
                "[ERROR] ❌ Authorization denied — соответствует разделу \"AclAuthorizer\". action=%s, topic=%s, reason=%s%n",
                action,
                topic,
                error.getMessage()
        );
    }

    private boolean isAuthorizationProblem(Throwable throwable) {
        return throwable instanceof AuthorizationException
                || throwable instanceof TopicAuthorizationException
                || containsAuthorizationMarker(throwable.getMessage());
    }

    private boolean containsAuthorizationMarker(String message) {
        return message != null && (
                message.contains("TOPIC_AUTHORIZATION_FAILED")
                        || message.contains("GROUP_AUTHORIZATION_FAILED")
                        || message.toLowerCase().contains("not authorized")
        );
    }

    private Throwable rootCause(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
