package com.example.kafkasecurity;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * RU: Фабрика Properties для insecure и secure режимов.
 * EN: Properties factory for insecure and secure client modes.
 *
 * RU: Здесь явно видны настройки из главы 11:
 * - security.protocol=SASL_SSL
 * - sasl.mechanism=PLAIN
 * - sasl.jaas.config
 * - ssl.truststore/keystore
 * EN: Chapter 11 settings are explicit here:
 * - security.protocol=SASL_SSL
 * - sasl.mechanism=PLAIN
 * - sasl.jaas.config
 * - ssl.truststore/keystore
 */
public final class KafkaSecurityPropertiesFactory {
    private KafkaSecurityPropertiesFactory() {
    }

    public static Properties insecureProducer(SecurityDemoConfig config, String clientId) {
        Properties props = baseProducer(config, clientId);
        // RU: В insecure-режиме intentionally НЕ задаём SSL/SASL.
        // EN: In insecure mode we intentionally DO NOT configure SSL/SASL.
        return props;
    }

    public static Properties insecureConsumer(SecurityDemoConfig config, String clientId) {
        Properties props = baseConsumer(config, clientId);
        return props;
    }

    public static Properties secureProducer(
            SecurityDemoConfig config,
            String clientId,
            String username,
            String password
    ) {
        Properties props = baseProducer(config, clientId);
        applySecurity(props, config, username, password);
        return props;
    }

    public static Properties secureConsumer(
            SecurityDemoConfig config,
            String clientId,
            String username,
            String password
    ) {
        Properties props = baseConsumer(config, clientId);
        applySecurity(props, config, username, password);
        return props;
    }

    private static Properties baseProducer(SecurityDemoConfig config, String clientId) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return props;
    }

    private static Properties baseConsumer(SecurityDemoConfig config, String clientId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.groupId());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return props;
    }

    private static void applySecurity(
            Properties props,
            SecurityDemoConfig config,
            String username,
            String password
    ) {
        // RU: Transport encryption + auth channel -> SASL_SSL.
        // EN: Transport encryption + auth channel -> SASL_SSL.
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");

        // RU: Механизм аутентификации в демо: SASL/PLAIN.
        // EN: Demo authentication mechanism: SASL/PLAIN.
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(
                SaslConfigs.SASL_JAAS_CONFIG,
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                        + "username=\"" + escapeJaas(username) + "\" "
                        + "password=\"" + escapeJaas(password) + "\";"
        );

        // RU: SSL keystore/truststore для TLS-шифрования и доверия сертификатам.
        // EN: SSL keystore/truststore for TLS encryption and certificate trust chain.
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, config.sslTruststoreLocation());
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, config.sslTruststorePassword());
        props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, config.sslKeystoreLocation());
        props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, config.sslKeystorePassword());
        props.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, config.sslKeyPassword());
    }

    private static String escapeJaas(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
