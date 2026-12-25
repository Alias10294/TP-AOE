package fr.aoe.producer;

import java.util.UUID;

public class OrderPublicationException extends RuntimeException {
    private final UUID orderId;

    public OrderPublicationException(UUID orderId, Throwable cause) {
        super("Kafka publication was not confirmed for order " + orderId, cause);
        this.orderId = orderId;
    }

    public UUID getOrderId() {
        return orderId;
    }
}
