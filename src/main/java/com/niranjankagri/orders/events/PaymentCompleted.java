package com.niranjankagri.orders.events;

import java.util.UUID;

/**
 * Event the payment service publishes to payments.completed. version counts the payment events of one order (1, 2,
 * 3, ...), so their order is known even if they arrive in another one; null from a producer that does not send it.
 */
public record PaymentCompleted(UUID eventId, Long orderId, Result result, Long version) {

    /** Whether the payment went through; FAILED cancels the order. */
    public enum Result {
        SUCCEEDED,
        FAILED
    }
}
