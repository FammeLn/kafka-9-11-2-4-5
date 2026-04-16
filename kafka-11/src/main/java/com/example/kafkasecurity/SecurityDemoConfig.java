package com.example.kafkasecurity;

import java.util.ArrayList;
import java.util.List;

/**
 * RU: Единая конфигурация демо-приложения (чтобы легко переключать режимы и параметры).
 * EN: Unified demo configuration (for easy insecure/secure switching and runtime overrides).
 *
 * RU: Значения читаются из System properties:
 * -Ddemo.mode=secure
 * -Ddemo.bootstrap.servers=localhost:9092
 * ...
 * EN: Values are read from System properties:
 * -Ddemo.mode=secure
 * -Ddemo.bootstrap.servers=localhost:9092
 * ...
 */
public record SecurityDemoConfig(
        DemoMode mode,
        String bootstrapServers,
        String allowedTopic,
        String deniedTopic,
        String groupId,
        int insecureMessageCount,
        String sslTruststoreLocation,
        String sslTruststorePassword,
        String sslKeystoreLocation,
        String sslKeystorePassword,
        String sslKeyPassword,
        String allowedUsername,
        String allowedPassword,
        String deniedUsername,
        String deniedPassword
) {
    public static SecurityDemoConfig fromSystemProperties() {
        return new SecurityDemoConfig(
                DemoMode.from(prop("demo.mode", "insecure")),
                prop("demo.bootstrap.servers", "localhost:9092"),
                prop("demo.topic.allowed", "security-demo-allowed"),
                prop("demo.topic.denied", "security-demo-restricted"),
                prop("demo.group.id", "security-demo-group"),
                Integer.parseInt(prop("demo.insecure.message.count", "6")),
                prop("demo.ssl.truststore.location", ""),
                prop("demo.ssl.truststore.password", ""),
                prop("demo.ssl.keystore.location", ""),
                prop("demo.ssl.keystore.password", ""),
                prop("demo.ssl.key.password", ""),
                prop("demo.sasl.allowed.username", "app-ok"),
                prop("demo.sasl.allowed.password", ""),
                prop("demo.sasl.denied.username", "app-denied"),
                prop("demo.sasl.denied.password", "")
        );
    }

    public void validateSecureSettings() {
        List<String> missing = new ArrayList<>();

        require(sslTruststoreLocation, "demo.ssl.truststore.location", missing);
        require(sslTruststorePassword, "demo.ssl.truststore.password", missing);
        require(sslKeystoreLocation, "demo.ssl.keystore.location", missing);
        require(sslKeystorePassword, "demo.ssl.keystore.password", missing);
        require(sslKeyPassword, "demo.ssl.key.password", missing);
        require(allowedUsername, "demo.sasl.allowed.username", missing);
        require(allowedPassword, "demo.sasl.allowed.password", missing);
        require(deniedUsername, "demo.sasl.denied.username", missing);
        require(deniedPassword, "demo.sasl.denied.password", missing);

        if (!missing.isEmpty()) {
            throw new IllegalStateException(
                    "Secure mode requires missing properties: " + String.join(", ", missing)
            );
        }
    }

    private static void require(String value, String fieldName, List<String> missing) {
        if (value == null || value.isBlank()) {
            missing.add(fieldName);
        }
    }

    private static String prop(String key, String defaultValue) {
        String value = System.getProperty(key);
        return value == null ? defaultValue : value;
    }
}
