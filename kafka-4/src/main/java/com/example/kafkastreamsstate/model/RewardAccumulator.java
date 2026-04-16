package com.example.kafkastreamsstate.model;

/**
 * RU: State-объект для накопления наград клиента.
 * EN: State object that accumulates customer rewards.
 */
public class RewardAccumulator {
    private String customerId;
    private String customerName;
    private long rewardPoints;
    private long purchasesCount;
    private double totalAmount;
    private long lastPurchaseTimestamp;

    public RewardAccumulator() {
    }

    public RewardAccumulator(
            String customerId,
            String customerName,
            long rewardPoints,
            long purchasesCount,
            double totalAmount,
            long lastPurchaseTimestamp
    ) {
        this.customerId = customerId;
        this.customerName = customerName;
        this.rewardPoints = rewardPoints;
        this.purchasesCount = purchasesCount;
        this.totalAmount = totalAmount;
        this.lastPurchaseTimestamp = lastPurchaseTimestamp;
    }

    public static RewardAccumulator empty(String customerId, String customerName) {
        return new RewardAccumulator(customerId, customerName, 0, 0, 0.0, 0L);
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getCustomerName() {
        return customerName;
    }

    public void setCustomerName(String customerName) {
        this.customerName = customerName;
    }

    public long getRewardPoints() {
        return rewardPoints;
    }

    public void setRewardPoints(long rewardPoints) {
        this.rewardPoints = rewardPoints;
    }

    public long getPurchasesCount() {
        return purchasesCount;
    }

    public void setPurchasesCount(long purchasesCount) {
        this.purchasesCount = purchasesCount;
    }

    public double getTotalAmount() {
        return totalAmount;
    }

    public void setTotalAmount(double totalAmount) {
        this.totalAmount = totalAmount;
    }

    public long getLastPurchaseTimestamp() {
        return lastPurchaseTimestamp;
    }

    public void setLastPurchaseTimestamp(long lastPurchaseTimestamp) {
        this.lastPurchaseTimestamp = lastPurchaseTimestamp;
    }

    @Override
    public String toString() {
        return "RewardAccumulator{" +
                "customerId='" + customerId + '\'' +
                ", customerName='" + customerName + '\'' +
                ", rewardPoints=" + rewardPoints +
                ", purchasesCount=" + purchasesCount +
                ", totalAmount=" + totalAmount +
                ", lastPurchaseTimestamp=" + lastPurchaseTimestamp +
                '}';
    }
}
