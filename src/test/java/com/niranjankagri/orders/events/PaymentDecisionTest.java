package com.niranjankagri.orders.events;

import static org.assertj.core.api.Assertions.assertThat;

import com.niranjankagri.orders.events.PaymentCompleted.Result;
import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderStatus;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Every combination of order state and payment event that leads to a different decision; no containers. */
class PaymentDecisionTest {

    /** An empty version means the producer did not send one. */
    @ParameterizedTest(name = "{0} (version {1}) + {2} (version {3}) -> {4}")
    @CsvSource({
        // the order waits for its payment: the first event decides, with or without a version
        "PLACED,    , SUCCEEDED,  , APPLY",
        "PLACED,    , FAILED,    2, APPLY",
        // the same payment reported again, or another failure for a cancelled order
        "PAID,     1, SUCCEEDED, 1, IGNORE",
        "CANCELLED, , FAILED,     , IGNORE",
        "CANCELLED,1, FAILED,    2, IGNORE",
        // an older failure arrives late: out of date
        "PAID,     2, FAILED,    1, STALE",
        "CANCELLED,2, FAILED,    1, STALE",
        // two successful payments: the customer may have paid twice, whichever of them arrives first
        "PAID,     1, SUCCEEDED, 2, CONFLICT",
        "PAID,     2, SUCCEEDED, 1, CONFLICT",
        "PAID,      , SUCCEEDED,  , CONFLICT",
        "PAID,     1, SUCCEEDED,  , CONFLICT",
        "PAID,      , SUCCEEDED, 1, CONFLICT",
        // an older success arrives late: the customer was charged, but the order is cancelled
        "CANCELLED,2, SUCCEEDED, 1, CONFLICT",
        // a newer event contradicts the order
        "CANCELLED,1, SUCCEEDED, 2, CONFLICT",
        "PAID,     1, FAILED,    2, CONFLICT",
        // one version, two results: the producer contradicts itself
        "PAID,     1, FAILED,    1, CONFLICT",
        "CANCELLED,1, SUCCEEDED, 1, CONFLICT",
        // a version is missing: which result is newer is unknown
        "CANCELLED, , SUCCEEDED, 1, CONFLICT",
        "CANCELLED,1, SUCCEEDED,  , CONFLICT",
        "PAID,      , FAILED,     , CONFLICT",
    })
    void decides(OrderStatus status, Long orderVersion, Result result, Long eventVersion, PaymentDecision expected) {
        Order order = new Order(1L, "customer", "SKU-1", 1, status, Instant.EPOCH, orderVersion);
        PaymentCompleted event = new PaymentCompleted(UUID.randomUUID(), 1L, result, eventVersion);

        assertThat(PaymentDecision.of(order, event)).isEqualTo(expected);
    }
}
