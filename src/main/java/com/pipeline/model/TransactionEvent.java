package com.pipeline.model;

public class TransactionEvent {
    public String productId;
    public double price;
    public int quantity;

    public TransactionEvent() {}

    public TransactionEvent(String productId, double price, int quantity) {
        this.productId = productId;
        this.price = price;
        this.quantity = quantity;
    }
}
