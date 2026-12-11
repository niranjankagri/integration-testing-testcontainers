package com.niranjankagri.orders.events;

import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.json.JsonMapper;

/**
 * Applies payment results to orders. Kafka delivers at least once, so the same event can arrive twice: each event id
 * is recorded in processed_events in the same transaction as the order change, and a known id is skipped.
 */
@Component
public class PaymentListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentListener.class);

    private final OrderRepository orders;
    private final PaymentConflicts conflicts;
    private final JdbcClient jdbc;
    private final JsonMapper json;
    private final MeterRegistry metrics;

    /** Spring injects the repository, the conflict store, the JDBC client for processed events and the JSON mapper. */
    public PaymentListener(
            OrderRepository orders,
            PaymentConflicts conflicts,
            JdbcClient jdbc,
            JsonMapper json,
            MeterRegistry metrics) {
        this.orders = orders;
        this.conflicts = conflicts;
        this.jdbc = jdbc;
        this.json = json;
        this.metrics = metrics;
    }

    /**
     * Handles one payment event in one transaction: parse and validate it, skip it if its id was seen before, then
     * mark the order PAID or CANCELLED. Only an order that is still PLACED changes. An event for a finished order is
     * ignored if it agrees or is out of date, and recorded for a person if it contradicts the order.
     */
    @KafkaListener(topics = Topics.PAYMENTS_COMPLETED)
    @Transactional
    public void on(String message) {
        PaymentCompleted event = json.readValue(message, PaymentCompleted.class); // broken JSON: not retried, see KafkaConfig
        if (event.eventId() == null || event.orderId() == null || event.result() == null) {
            throw new InvalidEventException("eventId, orderId and result are required: " + message);
        }
        if (event.version() != null && event.version() < 1) {
            throw new InvalidEventException("version must be 1 or more: " + message);
        }
        if (!markProcessed(event)) {
            log.info("Skipping event {}: already processed", event.eventId());
            recordOutcome("duplicate");
            return;
        }
        // An unknown order is retried: the event may have overtaken the order's own transaction. If it is still
        // unknown after the retries, the event goes to the dead-letter topic.
        Order order = orders.findWithLockById(event.orderId())
                .orElseThrow(() -> new UnknownOrderException(event.orderId()));
        switch (PaymentDecision.of(order, event)) {
            case APPLY -> {
                Order decided = order.withPayment(PaymentDecision.statusFor(event.result()), event.version());
                orders.save(decided);
                recordOutcome(decided.status().name().toLowerCase(Locale.ROOT));
            }
            case IGNORE -> {
                log.info("Order {} is already {}; payment event {} ignored", order.id(), order.status(), event.eventId());
                recordOutcome("ignored");
            }
            case STALE -> {
                log.info("Payment event {} for order {} is out of date; ignored", event.eventId(), order.id());
                recordOutcome("stale");
            }
            case CONFLICT -> {
                log.warn("Order {} is {} but payment event {} says {}", order.id(), order.status(), event.eventId(),
                        event.result());
                conflicts.record(order, event);
                recordOutcome("conflict");
            }
        }
    }

    /** Records a bounded outcome label; event ids and order ids must never become metric labels. */
    private void recordOutcome(String outcome) {
        // The listener transaction can still roll back after this method returns. Count only committed decisions.
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                metrics.counter("orders.payment.events", "outcome", outcome).increment();
            }
        });
    }

    /** Records the event id; false if it was recorded before. Rolled back with the transaction if anything fails. */
    private boolean markProcessed(PaymentCompleted event) {
        return jdbc.sql("INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING")
                        .param(event.eventId())
                        .update()
                == 1;
    }

    /** An event that can never be processed, however often it is retried. */
    public static class InvalidEventException extends RuntimeException {
        /** The message names the missing fields and quotes the event. */
        public InvalidEventException(String message) {
            super(message);
        }
    }

    /**
     * The event names an order this service does not know (yet). Retried, because the order's own transaction may not
     * have committed when the event arrived.
     */
    public static class UnknownOrderException extends RuntimeException {
        /** The message names the order id; the dead-letter record's exception header carries it. */
        public UnknownOrderException(Long orderId) {
            super("No order " + orderId);
        }
    }
}
