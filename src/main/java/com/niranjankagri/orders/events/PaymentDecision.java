package com.niranjankagri.orders.events;

import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderStatus;

/** What to do with a payment event, given what the order already says. */
enum PaymentDecision {
    /** The order waits for its payment: take the result over. */
    APPLY,
    /** The event says what the order already says, and no further money was taken: nothing to do. */
    IGNORE,
    /** An older failure than the event that decided the order, arriving late: out of date. */
    STALE,
    /** The event contradicts the order, or the customer may have paid for nothing or twice: a person has to decide. */
    CONFLICT;

    /** The status a payment result leads to. */
    static OrderStatus statusFor(PaymentCompleted.Result result) {
        return result == PaymentCompleted.Result.SUCCEEDED ? OrderStatus.PAID : OrderStatus.CANCELLED;
    }

    /**
     * Versions order the events of one order, whatever order they arrive in. If either version is missing, which
     * result is newer is unknown, so a contradiction is never treated as stale. A success is never stale either: the
     * customer's money was taken, however late the event arrives.
     */
    static PaymentDecision of(Order order, PaymentCompleted event) {
        if (order.status() == OrderStatus.PLACED) {
            return APPLY;
        }
        if (event.result() == PaymentCompleted.Result.SUCCEEDED) {
            boolean samePayment = order.status() == OrderStatus.PAID
                    && event.version() != null
                    && event.version().equals(order.paymentVersion());
            return samePayment ? IGNORE : CONFLICT;
        }
        if (event.version() != null && order.paymentVersion() != null && event.version() < order.paymentVersion()) {
            return STALE;
        }
        return order.status() == OrderStatus.CANCELLED ? IGNORE : CONFLICT;
    }
}
