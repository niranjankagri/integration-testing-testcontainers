package com.niranjankagri.orders;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.niranjankagri.orders.events.Topics;
import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderRepository;
import com.niranjankagri.orders.order.OrderService;
import com.niranjankagri.orders.order.OrderStatus;
import com.niranjankagri.orders.order.PlaceOrderInput;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Payment events of one order that arrive in the wrong order or contradict each other. Kafka keeps the order inside
 * one partition only: a dead-lettered event comes back late, and a producer that uses another key sends it to another
 * partition. The events are raw JSON, the contract other services see.
 */
@IntegrationTest
class PaymentOrderingTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    KafkaContainer kafkaContainer;

    @Autowired
    OrderService service;

    @Autowired
    OrderRepository orders;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    MeterRegistry metrics;

    @Autowired
    PlatformTransactionManager transactionManager;

    /** The customer was charged for an order that is already cancelled: kept cancelled, and flagged for a person. */
    @Test
    void tc313_aSuccessfulPaymentForACancelledOrderIsFlagged() {
        Order order = newOrder();
        sendPayment(order.id(), "FAILED", 1);
        awaitStatus(order, OrderStatus.CANCELLED);
        double before = outcomeCount("conflict");

        UUID success = sendPayment(order.id(), "SUCCEEDED", 2);

        awaitOutcome("conflict", before);
        assertThat(status(order)).isEqualTo(OrderStatus.CANCELLED);
        assertThat(conflictsOf(order)).isEqualTo(1);
        var conflict = jdbc.sql("SELECT * FROM payment_conflicts WHERE event_id = ?").param(success).query().singleRow();
        assertThat(conflict.get("order_status")).isEqualTo("CANCELLED");
        assertThat(conflict.get("payment_result")).isEqualTo("SUCCEEDED");
        assertThat(conflict.get("order_payment_version")).isEqualTo(1L);
        assertThat(conflict.get("event_payment_version")).isEqualTo(2L);
        assertThat(conflict.get("resolved_at")).isNull();
    }

    /** An older failure that arrives after the success is out of date: no change and no false alarm. */
    @Test
    void tc314_anOlderFailureArrivingAfterASuccessIsStale() {
        Order order = newOrder();
        sendPayment(order.id(), "SUCCEEDED", 2);
        awaitStatus(order, OrderStatus.PAID);
        double before = outcomeCount("stale");

        sendPayment(order.id(), "FAILED", 1);

        awaitOutcome("stale", before);
        assertThat(status(order)).isEqualTo(OrderStatus.PAID);
        assertThat(conflictsOf(order)).isZero();
    }

    /** The realistic cause of a late event: it was dead-lettered, and is replayed after a newer event was applied. */
    @Test
    void tc315_aReplayedDeadLetterCannotUndoANewerPayment() {
        long orderId = 8_765_432_109L;
        try (KafkaProbe dlt = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED_DLT)) {
            UUID failure = sendPayment(orderId, "FAILED", 1);
            ConsumerRecord<String, String> dead = dlt.awaitRecord(r -> r.value().contains(failure.toString()));
            jdbc.sql("""
                            INSERT INTO orders (id, customer, sku, quantity, status, created_at)
                            OVERRIDING SYSTEM VALUE
                            VALUES (?, 'late-order', 'SKU-1', 1, 'PLACED', now())
                            """)
                    .param(orderId)
                    .update();
            Order order = orders.findById(orderId).orElseThrow();
            sendPayment(orderId, "SUCCEEDED", 2);
            awaitStatus(order, OrderStatus.PAID);
            double before = outcomeCount("stale");

            kafka.send(Topics.PAYMENTS_COMPLETED, dead.key(), dead.value());

            awaitOutcome("stale", before);
            assertThat(status(order)).isEqualTo(OrderStatus.PAID);
            assertThat(conflictsOf(order)).isZero();
        }
    }

    /** A producer that does not send versions yet: the order of two contradicting events is unknown, so flag it. */
    @Test
    void tc316_contradictingEventsWithoutAVersionAreFlagged() {
        Order order = newOrder();
        sendPayment(order.id(), "SUCCEEDED", null);
        awaitStatus(order, OrderStatus.PAID);
        double before = outcomeCount("conflict");

        sendPayment(order.id(), "FAILED", null);

        awaitOutcome("conflict", before);
        assertThat(status(order)).isEqualTo(OrderStatus.PAID);
        assertThat(conflictsOf(order)).isEqualTo(1);
    }

    /**
     * Two events of one order handled at the same moment (other key, other partition, other instance). The test plays
     * the first handler: it cancels the order in an open transaction. The listener must wait for that decision and
     * then see it, not overwrite it with one based on the old status.
     */
    @Test
    void tc317_aConcurrentDecisionIsNotOverwritten() {
        Order order = newOrder();
        double before = outcomeCount("conflict");

        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            jdbc.sql("UPDATE orders SET status = 'CANCELLED' WHERE id = ?").param(order.id()).update();
            sendPayment(order.id(), "SUCCEEDED", 2);
            // Do not commit before the listener is really blocked on this order's row.
            await().atMost(TIMEOUT).until(() -> sessionsWaitingForALock() > 0);
        });

        awaitOutcome("conflict", before);
        assertThat(status(order)).isEqualTo(OrderStatus.CANCELLED);
        assertThat(conflictsOf(order)).isEqualTo(1);
    }

    /** Versions start at 1: anything lower can never be compared, so the event is invalid and is not retried. */
    @Test
    void tc318_anInvalidVersionGoesToTheDeadLetterTopic() {
        Order order = newOrder();
        try (KafkaProbe dlt = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED_DLT)) {
            UUID invalid = sendPayment(order.id(), "SUCCEEDED", 0);

            ConsumerRecord<String, String> dead = dlt.awaitRecord(r -> r.value().contains(invalid.toString()));
            assertThat(new String(dead.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE).value(), UTF_8))
                    .contains("/version").contains("minimum");
        }
        assertThat(status(order)).isEqualTo(OrderStatus.PLACED);
    }

    /** Two payments went through for one order, in either order of arrival: the customer may have paid twice. */
    @ParameterizedTest
    @CsvSource({"1, 2", "2, 1", ","})
    void tc335_aSecondSuccessfulPaymentIsFlagged(Integer firstVersion, Integer secondVersion) {
        Order order = newOrder();
        sendPayment(order.id(), "SUCCEEDED", firstVersion);
        awaitStatus(order, OrderStatus.PAID);
        double before = outcomeCount("conflict");

        UUID second = sendPayment(order.id(), "SUCCEEDED", secondVersion);

        awaitOutcome("conflict", before);
        assertThat(status(order)).isEqualTo(OrderStatus.PAID);
        assertThat(conflictsOf(order)).isEqualTo(1);
        var conflict = jdbc.sql("SELECT * FROM payment_conflicts WHERE event_id = ?").param(second).query().singleRow();
        assertThat(conflict.get("order_status")).isEqualTo("PAID");
        assertThat(conflict.get("payment_result")).isEqualTo("SUCCEEDED");
    }

    /** The same payment reported again under a new event id has the same version: not a second charge. */
    @Test
    void tc336_theSamePaymentReportedAgainIsIgnored() {
        Order order = newOrder();
        sendPayment(order.id(), "SUCCEEDED", 1);
        awaitStatus(order, OrderStatus.PAID);
        double before = outcomeCount("ignored");

        sendPayment(order.id(), "SUCCEEDED", 1);

        awaitOutcome("ignored", before);
        assertThat(conflictsOf(order)).isZero();
    }

    /** The success came first but arrives last. It is out of date, but the customer was charged all the same. */
    @Test
    void tc337_anOlderSuccessForACancelledOrderIsFlagged() {
        Order order = newOrder();
        sendPayment(order.id(), "FAILED", 2);
        awaitStatus(order, OrderStatus.CANCELLED);
        double before = outcomeCount("conflict");

        sendPayment(order.id(), "SUCCEEDED", 1);

        awaitOutcome("conflict", before);
        assertThat(status(order)).isEqualTo(OrderStatus.CANCELLED);
        assertThat(conflictsOf(order)).isEqualTo(1);
    }

    /** Places an order for a new customer through the service. */
    private Order newOrder() {
        return service.place(new PlaceOrderInput("customer-" + UUID.randomUUID(), "SKU-1", 1));
    }

    /** Sends a payment event keyed by order id, without the version field if it is null; returns its event id. */
    private UUID sendPayment(long orderId, String result, Integer version) {
        UUID eventId = UUID.randomUUID();
        String versionField = version == null ? "" : ", \"version\": " + version;
        kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(orderId), """
                {"eventId": "%s", "orderId": %d, "result": "%s"%s}""".formatted(eventId, orderId, result, versionField));
        return eventId;
    }

    private OrderStatus status(Order order) {
        return orders.findById(order.id()).orElseThrow().status();
    }

    private void awaitStatus(Order order, OrderStatus expected) {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(status(order)).isEqualTo(expected));
    }

    /** Waits until the listener has counted one more event with this outcome: the event under test is handled. */
    private void awaitOutcome(String outcome, double before) {
        await().atMost(TIMEOUT).untilAsserted(
                () -> assertThat(outcomeCount(outcome)).as("events counted as " + outcome).isEqualTo(before + 1));
    }

    private double outcomeCount(String outcome) {
        var counter = metrics.find("orders.payment.events").tag("outcome", outcome).counter();
        return counter == null ? 0 : counter.count();
    }

    private int conflictsOf(Order order) {
        return jdbc.sql("SELECT count(*) FROM payment_conflicts WHERE order_id = ?")
                .param(order.id())
                .query(Integer.class)
                .single();
    }

    private int sessionsWaitingForALock() {
        return jdbc.sql("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")
                .query(Integer.class)
                .single();
    }
}
