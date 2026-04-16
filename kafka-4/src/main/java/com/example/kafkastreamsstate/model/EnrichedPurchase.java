package com.example.kafkastreamsstate.model;

/**
 * RU: Результат join двух стримов:
 * Purchase + Customer для дополнительной аналитики.
 * EN: Join result of two streams:
 * Purchase + Customer for additional insight.
 */
public class EnrichedPurchase {
    private Purchase purchase;
    private Customer customer;

    public EnrichedPurchase() {
    }

    public EnrichedPurchase(Purchase purchase, Customer customer) {
        this.purchase = purchase;
        this.customer = customer;
    }

    public Purchase getPurchase() {
        return purchase;
    }

    public void setPurchase(Purchase purchase) {
        this.purchase = purchase;
    }

    public Customer getCustomer() {
        return customer;
    }

    public void setCustomer(Customer customer) {
        this.customer = customer;
    }

    @Override
    public String toString() {
        return "EnrichedPurchase{" +
                "purchase=" + purchase +
                ", customer=" + customer +
                '}';
    }
}
