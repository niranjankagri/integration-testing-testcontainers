package com.niranjankagri.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.niranjankagri.orders.events.ConsumerLagMetrics;
import com.niranjankagri.orders.events.OverduePayments;
import com.niranjankagri.orders.events.PaymentReconciliation;
import com.niranjankagri.orders.events.PaymentReconciliation.MissingEvent;
import com.niranjankagri.orders.events.Topics;
import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderRepository;
import com.niranjankagri.orders.order.OrderService;
import com.niranjankagri.orders.order.OrderStatus;
import com.niranjankagri.orders.order.PlaceOrderInput;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Payment events that never reach their order. Nothing fails when an event is missing, so no error is logged and no
 * record is dead-lettered: something has to look for it.
 */
@IntegrationTest
class MissingPaymentEventsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    OverduePayments overdue;

    @Autowired
    PaymentReconciliation reconciliation;

    @Autowired
    ConsumerLagMetrics lag;

    @Autowired
    KafkaListenerEndpointRegistry listeners;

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

    @Value("${spring.kafka.consumer.group-id}")
    String groupId;

    /** An order without a payment result counts as overdue after 15 minutes, and no longer once the result arrives. */
    @Test
    void tc319_anOrderWaitingTooLongForItsPaymentIsOverdue() throws Exception {
        double before = overdue.count();
        Order recent = newOrder();
        Order old = newOrder();
        makeOlder(recent, 14);
        makeOlder(old, 16);

        assertThat(overdue.count()).isEqualTo(before + 1);
        assertThat(metrics.get("orders.payment.overdue").gauge().value()).isEqualTo(before + 1);

        send(old, payment(UUID.randomUUID(), old));
        awaitPaid(old);
        assertThat(overdue.count()).isEqualTo(before);
    }

    /**
     * An operator moves the group's offset past an event nobody handled. Kafka calls it done and the lag is zero; only
     * the comparison with the database finds it. Replaying the event at the reported position repairs it.
     */
    @Test
    void tc320_anEventSkippedByAnOffsetResetIsFoundAndCanBeReplayed() throws Exception {
        Order order = newOrder();
        UUID eventId = UUID.randomUUID();
        String event = payment(eventId, order);
        RecordMetadata skipped;
        MessageListenerContainer listener = listener();
        stop(listener);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafkaContainer.getBootstrapServers()))) {
            skipped = send(order, event);
            var past = Map.of(
                    new TopicPartition(skipped.topic(), skipped.partition()),
                    new OffsetAndMetadata(skipped.offset() + 1));
            // Kafka refuses while the stopped listener is still a member of the group.
            await().atMost(TIMEOUT).ignoreExceptions().until(() -> {
                admin.alterConsumerGroupOffsets(groupId, past).all().get();
                return true;
            });
        } finally {
            listener.start();
        }
        awaitNoLag();
        assertThat(status(order)).isEqualTo(OrderStatus.PLACED);

        assertThat(reconciliation.check())
                .containsExactly(new MissingEvent(skipped.partition(), skipped.offset(), eventId));
        reconciliation.run();
        assertThat(missingGauge()).isEqualTo(1);

        send(order, event);
        awaitPaid(order);
        assertThat(reconciliation.check()).isEmpty();
        reconciliation.run();
        assertThat(missingGauge()).isZero();
    }

    /** No false alarm for events that were handled in another way: a duplicate, and two kinds of dead letter. */
    @Test
    void tc321_duplicatesAndDeadLettersAreNotMissing() throws Exception {
        Order order = newOrder();
        String event = payment(UUID.randomUUID(), order);
        send(order, event);
        send(order, event);
        send(order, "{\"eventId\": \"broken");
        kafka.send(Topics.PAYMENTS_COMPLETED, "unknown", """
                {"eventId": "%s", "orderId": 7654321098, "result": "SUCCEEDED"}""".formatted(UUID.randomUUID())).get();
        awaitNoLag();

        assertThat(reconciliation.check()).isEmpty();
    }

    /**
     * An event that still waits is not missing. And checking is read-only: if the check committed its own position, the
     * service would skip the waiting event, the very loss it looks for.
     */
    @Test
    void tc322_aWaitingEventIsNotMissingAndTheCheckDoesNotSkipIt() throws Exception {
        Order handled = newOrder();
        Order waiting = newOrder();
        // Both in one partition: the check reads it because of the handled event, and fetches the waiting one with it.
        sendToPartitionZero(handled);
        awaitPaid(handled);
        awaitNoLag();
        MessageListenerContainer listener = listener();
        stop(listener);
        try {
            sendToPartitionZero(waiting);

            assertThat(reconciliation.check()).isEmpty();
            assertThat(lag.paymentLag()).isEqualTo(1);
        } finally {
            listener.start();
        }
        awaitPaid(waiting);
    }

    /** Places an order for a new customer through the service. */
    private Order newOrder() {
        return service.place(new PlaceOrderInput("customer-" + UUID.randomUUID(), "SKU-1", 1));
    }

    private void makeOlder(Order order, int minutes) {
        jdbc.sql("UPDATE orders SET created_at = created_at - make_interval(mins => ?) WHERE id = ?")
                .param(minutes)
                .param(order.id())
                .update();
    }

    private static String payment(UUID eventId, Order order) {
        return """
                {"eventId": "%s", "orderId": %d, "result": "SUCCEEDED", "version": 1}""".formatted(eventId, order.id());
    }

    /** Sends a payment event keyed by order id and waits until Kafka has it; returns where it is. */
    private RecordMetadata send(Order order, String event) throws Exception {
        return kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(order.id()), event).get().getRecordMetadata();
    }

    private void sendToPartitionZero(Order order) throws Exception {
        String event = payment(UUID.randomUUID(), order);
        kafka.send(Topics.PAYMENTS_COMPLETED, 0, String.valueOf(order.id()), event).get();
    }

    private MessageListenerContainer listener() {
        return listeners.getListenerContainers().iterator().next();
    }

    private static void stop(MessageListenerContainer listener) {
        listener.stop();
        await().atMost(TIMEOUT).until(() -> !listener.isRunning());
    }

    private OrderStatus status(Order order) {
        return orders.findById(order.id()).orElseThrow().status();
    }

    private void awaitPaid(Order order) {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(status(order)).isEqualTo(OrderStatus.PAID));
    }

    private void awaitNoLag() {
        await().atMost(TIMEOUT).until(() -> lag.paymentLag() == 0);
    }

    private double missingGauge() {
        return metrics.get("orders.payment.events.missing").gauge().value();
    }
}
