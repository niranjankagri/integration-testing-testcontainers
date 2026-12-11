package com.niranjankagri.orders.events;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Orders that have waited too long for their payment result. Notices a payment event that never arrived, also when it
 * was never sent; PaymentReconciliation finds the ones that were sent and lost.
 */
@Component
public class OverduePayments {

    private final JdbcClient jdbc;
    private final Clock clock;
    private final Duration overdueAfter;

    public OverduePayments(
            JdbcClient jdbc,
            Clock clock,
            MeterRegistry registry,
            @Value("${orders.payment.overdue-after:15m}") Duration overdueAfter) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.overdueAfter = overdueAfter;
        registry.gauge("orders.payment.overdue", this, OverduePayments::count);
    }

    /** Counts orders still PLACED after the allowed time. */
    public double count() {
        return jdbc.sql("SELECT count(*) FROM orders WHERE status = 'PLACED' AND created_at < :limit")
                .param("limit", clock.instant().minus(overdueAfter).atOffset(ZoneOffset.UTC))
                .query(Long.class)
                .single();
    }
}
