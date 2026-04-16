package com.example.kafkastreamsstate.model;

/**
 * RU: Справочная информация о клиенте.
 * EN: Customer reference information.
 */
public class Customer {
    private String customerId;
    private String name;
    private String loyaltyTier;

    public Customer() {
    }

    public Customer(String customerId, String name, String loyaltyTier) {
        this.customerId = customerId;
        this.name = name;
        this.loyaltyTier = loyaltyTier;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getLoyaltyTier() {
        return loyaltyTier;
    }

    public void setLoyaltyTier(String loyaltyTier) {
        this.loyaltyTier = loyaltyTier;
    }

    @Override
    public String toString() {
        return "Customer{" +
                "customerId='" + customerId + '\'' +
                ", name='" + name + '\'' +
                ", loyaltyTier='" + loyaltyTier + '\'' +
                '}';
    }
}
