package com.niranjankagri.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import com.niranjankagri.orders.events.Topics;
import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderRepository;
import com.niranjankagri.orders.order.OrderService;
import com.niranjankagri.orders.order.OrderStatus;
import com.niranjankagri.orders.order.PlaceOrderInput;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The running service keeps to the event schemas in src/main/resources/schemas, as producer and as consumer. */
@IntegrationTest
class EventContractTest {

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
    JsonMapper json;

    /** What really arrives in Kafka matches the schema, and every field it has is in the schema. */
    @Test
    void tc323_aPublishedOrderMatchesItsSchema() throws Exception {
        JsonNode schema = json.readTree(Files.readString(Path.of("src/main/resources/schemas/order-placed/v1.json")));
        try (KafkaProbe probe = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.ORDERS_PLACED)) {
            Order order = newOrder();
            JsonNode event = json.readTree(probe.awaitRecord(r -> String.valueOf(order.id()).equals(r.key())).value());

            assertThat(SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
                            .getSchema(schema)
                            .validate(event))
                    .isEmpty();
            assertThat(schema.get("properties").propertyNames()).containsAll(event.propertyNames());
        }
    }

    /** The payment service may add fields without asking: the service ignores what it does not know. */
    @Test
    void tc324_unknownFieldsAreIgnored() {
        Order order = newOrder();

        send(order, """
                {"eventId": "%s", "orderId": %d, "result": "SUCCEEDED", "currency": "EUR", "card": {"brand": "x"}}"""
                .formatted(UUID.randomUUID(), order.id()));

        awaitStatus(order, OrderStatus.PAID);
    }

    /** A result this version does not know: no guess. It can be replayed after an upgrade, so it is not recorded. */
    @Test
    void tc325_aNewPaymentResultIsDeadLetteredAndNotRecorded() {
        Order order = newOrder();
        UUID eventId = UUID.randomUUID();

        awaitDeadLetter(order, eventId, """
                {"eventId": "%s", "orderId": %d, "result": "REFUNDED", "version": 1}"""
                .formatted(eventId, order.id()));

        assertThat(isRecorded(eventId)).isFalse();
        assertThat(status(order)).isEqualTo(OrderStatus.PLACED);
        // and the order is not blocked
        send(order, """
                {"eventId": "%s", "orderId": %d, "result": "SUCCEEDED", "version": 2}"""
                .formatted(UUID.randomUUID(), order.id()));
        awaitStatus(order, OrderStatus.PAID);
    }

    /**
     * JSON libraries are helpful: by default 0 becomes the first enum value (SUCCEEDED), 12.7 becomes 12 and "12"
     * becomes 12. For a payment that is a wrong guess about money, so each must be refused.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "{\"eventId\": \"%s\", \"orderId\": %d, \"result\": 0}",
        "{\"eventId\": \"%s\", \"orderId\": %d, \"result\": \"0\"}",
        "{\"eventId\": \"%s\", \"orderId\": %d.7, \"result\": \"SUCCEEDED\"}",
        "{\"eventId\": \"%s\", \"orderId\": \"%d\", \"result\": \"SUCCEEDED\"}",
        "{\"eventId\": \"%s\", \"orderId\": %d, \"result\": \"FAILED\", \"result\": \"SUCCEEDED\"}",
    })
    void tc326_aWronglyTypedPaymentPaysNothing(String event) {
        Order order = newOrder();
        UUID eventId = UUID.randomUUID();

        awaitDeadLetter(order, eventId, event.formatted(eventId, order.id()));

        assertThat(status(order)).isEqualTo(OrderStatus.PLACED);
        assertThat(isRecorded(eventId)).isFalse();
    }

    /** Places an order for a new customer through the service. */
    private Order newOrder() {
        return service.place(new PlaceOrderInput("customer-" + UUID.randomUUID(), "SKU-1", 1));
    }

    private void send(Order order, String event) {
        kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(order.id()), event);
    }

    /** Sends the event and waits until it is in the dead-letter topic. */
    private void awaitDeadLetter(Order order, UUID eventId, String event) {
        try (KafkaProbe dlt = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED_DLT)) {
            send(order, event);
            dlt.awaitRecord(r -> r.value().contains(eventId.toString()));
        }
    }

    private OrderStatus status(Order order) {
        return orders.findById(order.id()).orElseThrow().status();
    }

    private void awaitStatus(Order order, OrderStatus expected) {
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(status(order)).isEqualTo(expected));
    }

    private boolean isRecorded(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM processed_events WHERE event_id = ?")
                        .param(eventId)
                        .query(Integer.class)
                        .single()
                > 0;
    }
}
