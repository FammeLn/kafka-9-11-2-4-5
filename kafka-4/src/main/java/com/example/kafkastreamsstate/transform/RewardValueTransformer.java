package com.example.kafkastreamsstate.transform;

import com.example.kafkastreamsstate.model.Customer;
import com.example.kafkastreamsstate.model.EnrichedPurchase;
import com.example.kafkastreamsstate.model.Purchase;
import com.example.kafkastreamsstate.model.RewardAccumulator;
import org.apache.kafka.streams.kstream.ValueTransformerWithKey;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * RU: Stateful ValueTransformer:
 * читает/пишет state store и обновляет RewardAccumulator.
 * EN: Stateful ValueTransformer:
 * reads/writes state store and updates RewardAccumulator.
 */
public class RewardValueTransformer implements ValueTransformerWithKey<String, EnrichedPurchase, RewardAccumulator> {
    private final String storeName;
    private KeyValueStore<String, RewardAccumulator> rewardStore;

    public RewardValueTransformer(String storeName) {
        this.storeName = storeName;
    }

    @SuppressWarnings("unchecked")
    @Override
    public void init(ProcessorContext context) {
        rewardStore = (KeyValueStore<String, RewardAccumulator>) context.getStateStore(storeName);
        // RU: Data locality — state store локален этому task, а changelog даёт восстановление после сбоев.
        // EN: Data locality — state store is local to this task, and changelog enables recovery after failures.
        System.out.printf(
                "[STORE] Chapter 4.3: State store initialized (name=%s, taskId=%s) — local state with fault-tolerant changelog%n",
                storeName,
                context.taskId()
        );
    }

    @Override
    public RewardAccumulator transform(String customerId, EnrichedPurchase enrichedPurchase) {
        if (customerId == null || enrichedPurchase == null || enrichedPurchase.getPurchase() == null) {
            return null;
        }

        Purchase purchase = enrichedPurchase.getPurchase();
        Customer customer = enrichedPurchase.getCustomer();
        String customerName = customer == null ? "unknown" : customer.getName();
        String loyaltyTier = customer == null ? "standard" : customer.getLoyaltyTier();

        RewardAccumulator current = rewardStore.get(customerId);
        if (current == null) {
            current = RewardAccumulator.empty(customerId, customerName);
        }

        long pointsToAdd = calculatePoints(purchase, loyaltyTier);
        current.setCustomerName(customerName);
        current.setRewardPoints(current.getRewardPoints() + pointsToAdd);
        current.setPurchasesCount(current.getPurchasesCount() + 1);
        current.setTotalAmount(round2(current.getTotalAmount() + purchase.getAmount()));
        current.setLastPurchaseTimestamp(purchase.getTimestamp());

        rewardStore.put(customerId, current);

        System.out.printf(
                "[STATE] Chapter 4.2: Stateful operation — updated RewardAccumulator for customer %s (+%d points)%n",
                customerId,
                pointsToAdd
        );
        System.out.printf(
                "[STORE] Chapter 4.3: Using state store for previously seen data → rewards = %d%n",
                current.getRewardPoints()
        );
        return current;
    }

    @Override
    public void close() {
        // no-op
    }

    private long calculatePoints(Purchase purchase, String loyaltyTier) {
        long base = Math.max(1L, Math.round(purchase.getAmount()));
        long departmentBonus = switch (purchase.getDepartment().toLowerCase()) {
            case "electronics" -> 20L;
            case "cafe" -> 5L;
            default -> 10L;
        };

        double tierMultiplier = switch (loyaltyTier.toLowerCase()) {
            case "gold" -> 2.0;
            case "silver" -> 1.5;
            default -> 1.0;
        };
        return Math.round((base + departmentBonus) * tierMultiplier);
    }

    private double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
