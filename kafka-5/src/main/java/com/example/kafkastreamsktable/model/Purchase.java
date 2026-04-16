package com.example.kafkastreamsktable.model;

/**
 * RU: Событие покупки ZMart.
 * EN: ZMart purchase event.
 */
public class Purchase {
    private String customerId;
    private String item;
    private String department;
    private double amount;
    private String storeId;
    private long timestamp;

    public Purchase() {
    }

    public Purchase(String customerId, String item, String department, double amount, String storeId, long timestamp) {
        this.customerId = customerId;
        this.item = item;
        this.department = department;
        this.amount = amount;
        this.storeId = storeId;
        this.timestamp = timestamp;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getItem() {
        return item;
    }

    public void setItem(String item) {
        this.item = item;
    }

    public String getDepartment() {
        return department;
    }

    public void setDepartment(String department) {
        this.department = department;
    }

    public double getAmount() {
        return amount;
    }

    public void setAmount(double amount) {
        this.amount = amount;
    }

    public String getStoreId() {
        return storeId;
    }

    public void setStoreId(String storeId) {
        this.storeId = storeId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "Purchase{" +
                "customerId='" + customerId + '\'' +
                ", item='" + item + '\'' +
                ", department='" + department + '\'' +
                ", amount=" + amount +
                ", storeId='" + storeId + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }
}
