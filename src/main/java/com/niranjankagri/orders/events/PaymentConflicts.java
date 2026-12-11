package com.niranjankagri.orders.events;

import com.niranjankagri.orders.order.Order;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Payment results that contradict the order, and possible double charges, kept until a person resolves them, and how many are open. */
@Component
public class PaymentConflicts {

    private final JdbcClient jdbc;

    /** The gauge is read from the database, so an open conflict stays visible after a restart. */
    public PaymentConflicts(JdbcClient jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        registry.gauge("orders.payment.conflicts.open", this, PaymentConflicts::countOpen);
    }

    /** Records a conflict in the current transaction. */
    public void record(Order order, PaymentCompleted event) {
        jdbc.sql("""
                        INSERT INTO payment_conflicts (event_id, order_id, order_status, payment_result,
                                                       order_payment_version, event_payment_version)
                        VALUES (:eventId, :orderId, :orderStatus, :result, :orderVersion, :eventVersion)
                        """)
                .param("eventId", event.eventId())
                .param("orderId", order.id())
                .param("orderStatus", order.status().name())
                .param("result", event.result().name())
                .param("orderVersion", order.paymentVersion())
                .param("eventVersion", event.version())
                .update();
    }

    /** Counts conflicts nobody has resolved yet. */
    public double countOpen() {
        return jdbc.sql("SELECT count(*) FROM payment_conflicts WHERE resolved_at IS NULL")
                .query(Long.class)
                .single();
    }
}
