package com.niranjankagri.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.niranjankagri.orders.events.ConsumerLagMetrics;
import com.niranjankagri.orders.events.Topics;
import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderRepository;
import com.niranjankagri.orders.order.OrderService;
import com.niranjankagri.orders.order.OrderStatus;
import com.niranjankagri.orders.order.PlaceOrderInput;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigOp.OpType;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

/** The dead-letter topic itself: what reaches it, how long it stays, and what happens when it cannot be written. */
@IntegrationTest
class DeadLetterTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final ConfigResource DLT =
            new ConfigResource(ConfigResource.Type.TOPIC, Topics.PAYMENTS_COMPLETED_DLT);

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    KafkaContainer kafkaContainer;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    OrderService service;

    @Autowired
    OrderRepository orders;

    @Autowired
    ConsumerLagMetrics lag;

    @Autowired
    MeterRegistry metrics;

    /**
     * The dead-letter topic refuses the record. The event must not be lost: it waits, and so do the events behind it in
     * its partition, until the topic works again.
     */
    @Test
    void tc331_anEventIsNotLostWhileTheDeadLetterTopicRefusesIt() throws Exception {
        Order order = newOrder();
        double before = outcomeCount("recovery_failed");
        String broken = "{\"eventId\": \"broken " + UUID.randomUUID();
        try (KafkaProbe dlt = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED_DLT)) {
            // No record fits into one byte.
            configureDeadLetterTopic(new AlterConfigOp(
                    new ConfigEntry(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, "1"), OpType.SET));
            try {
                kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(order.id()), broken).get();
                kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(order.id()), payment(order)).get();

                await().atMost(TIMEOUT).until(() -> outcomeCount("recovery_failed") > before);
                assertThat(lag.paymentLag()).as("both events wait").isEqualTo(2);
                assertThat(status(order)).isEqualTo(OrderStatus.PLACED);
            } finally {
                kafkaAdmin.initialize(); // sets the topic's own value again
            }

            dlt.awaitRecord(r -> broken.equals(r.value()));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(status(order)).isEqualTo(OrderStatus.PAID));
        }
    }

    /** A message without content can never become a payment: dead-lettered at the first attempt. */
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "   "})
    void tc332_anEmptyMessageIsDeadLetteredWithoutARetry(String message) {
        String key = "empty-" + UUID.randomUUID();
        double before = outcomeCount("delivery_failed");
        try (KafkaProbe dlt = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED_DLT)) {
            kafka.send(Topics.PAYMENTS_COMPLETED, key, message);

            ConsumerRecord<String, String> dead = dlt.awaitRecord(r -> key.equals(r.key()));
            assertThat(Objects.equals(dead.value(), message)).isTrue();
        }
        assertThat(outcomeCount("delivery_failed")).isEqualTo(before + 1);
    }

    /**
     * A dead letter is larger than the event: Spring Kafka adds headers about the failure. If it did not fit into the
     * dead-letter topic, the event would be tried again forever and block its partition.
     */
    @ParameterizedTest
    @ValueSource(ints = {400_000, 1_048_000}) // the second is as large as an event can be: Kafka allows 1 MiB
    void tc334_aLargeInvalidEventDoesNotBlockItsPartition(int size) throws Exception {
        Order order = newOrder();
        String invalid = "{\"note\": \"" + "x".repeat(size) + "\"}";

        kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(order.id()), invalid).get();
        kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(order.id()), payment(order)).get();

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(status(order)).isEqualTo(OrderStatus.PAID));
    }

    /**
     * Dead letters stay for 30 days. Kafka's default is 7, too short for a fix and a deployment. The setting must also
     * reach a topic that exists already, so the test removes it and lets the service start its topics again.
     */
    @Test
    void tc333_deadLettersAreKeptForThirtyDays() throws Exception {
        configureDeadLetterTopic(new AlterConfigOp(
                new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, null), OpType.DELETE));

        kafkaAdmin.initialize();

        try (Admin admin = admin()) {
            String retention = admin.describeConfigs(List.of(DLT)).all().get().get(DLT)
                    .get(TopicConfig.RETENTION_MS_CONFIG).value();
            assertThat(Duration.ofMillis(Long.parseLong(retention))).isEqualTo(Duration.ofDays(30));
        }
    }

    /** Places an order for a new customer through the service. */
    private Order newOrder() {
        return service.place(new PlaceOrderInput("customer-" + UUID.randomUUID(), "SKU-1", 1));
    }

    private static String payment(Order order) {
        return """
                {"eventId": "%s", "orderId": %d, "result": "SUCCEEDED"}""".formatted(UUID.randomUUID(), order.id());
    }

    private void configureDeadLetterTopic(AlterConfigOp change) throws Exception {
        try (Admin admin = admin()) {
            admin.incrementalAlterConfigs(Map.of(DLT, List.of(change))).all().get();
        }
    }

    private Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", kafkaContainer.getBootstrapServers()));
    }

    private OrderStatus status(Order order) {
        return orders.findById(order.id()).orElseThrow().status();
    }

    private double outcomeCount(String outcome) {
        var counter = metrics.find("orders.payment.events").tag("outcome", outcome).counter();
        return counter == null ? 0 : counter.count();
    }
}
