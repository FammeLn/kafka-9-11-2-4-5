package com.example.kafkasecurity;

/**
 * RU: Точка входа в учебный проект главы 11 (Securing Kafka).
 * EN: Entry point for Chapter 11 educational project (Securing Kafka).
 *
 * RU: По требованию демо запускает producer/consumer в отдельных потоках внутри runner-классов.
 * EN: Per demo requirements, producer/consumer run in separate threads inside runner classes.
 */
public class KafkaSecurityDemo {
    public static void main(String[] args) {
        SecurityDemoConfig config = SecurityDemoConfig.fromSystemProperties();

        System.out.println("==========================================================");
        System.out.println(" KafkaSecurityDemo-Chapter11 | Securing Kafka");
        System.out.println("==========================================================");
        System.out.printf("[MAIN] Mode=%s, bootstrap=%s%n", config.mode(), config.bootstrapServers());
        System.out.printf("[MAIN] Topics: allowed=%s, denied=%s%n", config.allowedTopic(), config.deniedTopic());

        switch (config.mode()) {
            case INSECURE -> {
                new InsecureDemoRunner(config).run();
                System.out.println("[MAIN] ✅ Insecure comparison scenario completed.");
            }
            case SECURE -> {
                new SecureDemoRunner(config).run();
                System.out.println("[MAIN] ✅ Secure scenario completed.");
            }
            case BOTH -> {
                new InsecureDemoRunner(config).run();
                new SecureDemoRunner(config).run();
                System.out.println("[MAIN] ✅ Both scenarios completed.");
            }
            default -> throw new IllegalStateException("Unexpected mode: " + config.mode());
        }
    }
}
