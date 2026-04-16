package com.example.kafkasecurity;

/**
 * RU: Режимы демонстрации безопасности.
 * EN: Security demonstration modes.
 */
public enum DemoMode {
    INSECURE,
    SECURE,
    BOTH;

    public static DemoMode from(String value) {
        if (value == null || value.isBlank()) {
            return INSECURE;
        }
        return switch (value.trim().toLowerCase()) {
            case "insecure" -> INSECURE;
            case "secure" -> SECURE;
            case "both" -> BOTH;
            default -> throw new IllegalArgumentException("Unknown demo mode: " + value);
        };
    }
}
