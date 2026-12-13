package com.niranjankagri.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.niranjankagri.orders.events.OutboxEventStore;
import com.niranjankagri.orders.events.Topics;
import com.niranjankagri.orders.order.Order;
import com.niranjankagri.orders.order.OrderService;
import com.niranjankagri.orders.order.PlaceOrderInput;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The outbox when Kafka says no: an event Kafka can never accept, and Kafka being down for a while.
 *
 * Found with tc338 on 13 Dec 2026: the relay released a failed event and stopped, and the next poll claimed the same
 * oldest event again, so one event Kafka refused for good (here 2.5 MB, over the 2 MiB max.request.size) held back
 * every other order's event forever. Now such an event is parked with its error and the relay goes on.
 *
 * This class pauses Kafka and fills the outbox with broken rows, so it has its own PostgreSQL and Kafka and starts its
 * own service instance per test (like OutboxCrashRecoveryTest); the shared test context is not disturbed.
 */
@Testcontainers
class OutboxFailureTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    /** Over the producer's max.request.size of 2 MiB (application.properties): Kafka refuses it every time. */
    private static final String TOO_LARGE = "x".repeat(2_500_000);

    @Container
    static final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18-alpine"));

    @Container
    static final KafkaContainer kafka = TestcontainersConfiguration.newKafka();

    /** Each test starts from an empty outbox (orders may stay; they do not matter here). */
    @AfterEach
    void emptyTheOutbox() {
        jdbc().sql("DELETE FROM outbox_events").update();
    }

    @Test
    void tc338_anEventKafkaCanNeverAcceptIsParkedAndDoesNotHoldBackOtherOrders() {
        try (ConfigurableApplicationContext instance = startInstance();
                KafkaProbe probe = new KafkaProbe(kafka.getBootstrapServers(), Topics.ORDERS_PLACED)) {
            UUID tooLarge = insertEvent(999_999, TOO_LARGE);

            // Before the fix this order's event never left the outbox.
            Order order = place(instance, "poison");
            probe.awaitRecord(record -> Long.toString(order.id()).equals(record.key()));

            Map<String, Object> parked = row(tooLarge);
            assertThat(parked.get("parked_at")).isNotNull();
            assertThat(parked.get("published_at")).isNull();
            assertThat(parked.get("claim_token")).as("a parked event is not owned by a relay").isNull();
            assertThat((String) parked.get("last_error")).contains("RecordTooLargeException");

            MeterRegistry metrics = instance.getBean(MeterRegistry.class);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(metrics.get("orders.outbox.parked").gauge().value()).isEqualTo(1);
                assertThat(metrics.get("orders.outbox.pending").gauge().value())
                        .as("a parked event is not pending: the stalled-outbox alert stays quiet")
                        .isZero();
                assertThat(metrics.get("orders.outbox.oldest.pending.seconds").gauge().value()).isZero();
            });
            assertThat(metrics.get("orders.outbox.parked.events").counter().count()).isEqualTo(1);
            assertThat(metrics.get("orders.outbox.publish.failures").counter().count())
                    .as("parked at once, not retried in a loop")
                    .isZero();
        }
    }

    @Test
    void tc339_aParkedEventHoldsBackOnlyItsOwnOrderUntilAnOperatorRequeuesIt() {
        try (ConfigurableApplicationContext instance = startInstance();
                KafkaProbe probe = new KafkaProbe(kafka.getBootstrapServers(), Topics.ORDERS_PLACED)) {
            long aggregate = 888_888;
            UUID first = insertEvent(aggregate, TOO_LARGE);
            UUID second = insertEvent(aggregate, "{\"step\":2}");
            await().atMost(TIMEOUT).until(() -> row(first).get("parked_at") != null);

            // Another order still goes out: the relay is running and has seen the second event.
            Order other = place(instance, "other");
            probe.awaitRecord(record -> Long.toString(other.id()).equals(record.key()));
            assertThat(row(second).get("published_at"))
                    .as("the later event of the parked event's order waits: per-order order is kept")
                    .isNull();
            assertThat(row(second).get("parked_at")).isNull();

            // The operator fixes the payload, then requeues; a second requeue changes nothing.
            jdbc().sql("UPDATE outbox_events SET payload = '{\"step\":1}' WHERE event_id = ?").param(first).update();
            OutboxEventStore store = instance.getBean(OutboxEventStore.class);
            assertThat(store.requeueParked(first)).isTrue();
            assertThat(store.requeueParked(first)).isFalse();

            List<ConsumerRecord<String, String>> sent =
                    probe.awaitRecords(record -> Long.toString(aggregate).equals(record.key()), 2);
            assertThat(sent).extracting(ConsumerRecord::value).containsExactly("{\"step\":1}", "{\"step\":2}");
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(row(first).get("published_at")).isNotNull();
                assertThat(row(first).get("last_error")).isNull();
                assertThat(row(second).get("published_at")).isNotNull();
            });
        }
    }

    @Test
    void tc340_ordersPlacedWhileKafkaIsDownAreKeptAndTheirEventsGoOutInOrderAfterwards() {
        try (ConfigurableApplicationContext instance = startInstance();
                KafkaProbe probe = new KafkaProbe(kafka.getBootstrapServers(), Topics.ORDERS_PLACED)) {
            // One event first, so the producer knows the topic: with no metadata, send() itself would block 60 s.
            Order warmUp = place(instance, "warm-up");
            probe.awaitRecord(record -> Long.toString(warmUp.id()).equals(record.key()));
            MeterRegistry metrics = instance.getBean(MeterRegistry.class);

            List<Order> placed;
            kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
            try {
                // Placing an order never waits for Kafka: the order and its outbox row commit together.
                placed = IntStream.range(0, 3).mapToObj(i -> place(instance, "outage-" + i)).toList();
                await().atMost(TIMEOUT).untilAsserted(() -> {
                    assertThat(metrics.get("orders.outbox.publish.failures").counter().count()).isPositive();
                    assertThat(metrics.get("orders.outbox.pending").gauge().value()).isEqualTo(3);
                });
                assertThat(metrics.get("orders.outbox.parked").gauge().value())
                        .as("Kafka being down is retried, never parked")
                        .isZero();
            } finally {
                kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
            }

            await().atMost(Duration.ofSeconds(60))
                    .untilAsserted(() -> assertThat(metrics.get("orders.outbox.pending").gauge().value()).isZero());
            for (Order order : placed) {
                probe.awaitRecord(record -> Long.toString(order.id()).equals(record.key()));
            }
            // Published one after another in the order they were placed.
            List<OffsetDateTime> publishedAt = jdbc().sql("""
                            SELECT published_at FROM outbox_events
                            WHERE aggregate_id IN (:ids)
                            ORDER BY created_at, event_id
                            """)
                    .param("ids", placed.stream().map(Order::id).toList())
                    .query(OffsetDateTime.class)
                    .list();
            assertThat(publishedAt).hasSize(3).isSorted();
            assertThat(metrics.get("orders.outbox.parked.events").counter().count()).isZero();
        }
    }

    private static ConfigurableApplicationContext startInstance() {
        return ServiceInstance.start(
                postgres, kafka, "outbox-failure-test", null, "--orders.outbox.poll-interval-ms=100");
    }

    private static Order place(ConfigurableApplicationContext instance, String customer) {
        return instance.getBean(OrderService.class)
                .place(new PlaceOrderInput(customer + "-" + UUID.randomUUID(), "SKU-TEA", 1));
    }

    /** An outbox row written straight to the database, as a buggy producer or a future event type could. */
    private static UUID insertEvent(long aggregateId, String payload) {
        UUID eventId = UUID.randomUUID();
        jdbc().sql("""
                        INSERT INTO outbox_events (event_id, aggregate_id, topic, payload, created_at)
                        VALUES (?, ?, ?, ?, clock_timestamp())
                        """)
                .params(eventId, aggregateId, Topics.ORDERS_PLACED, payload)
                .update();
        return eventId;
    }

    private static Map<String, Object> row(UUID eventId) {
        return jdbc().sql("""
                        SELECT published_at, parked_at, last_error, claim_token
                        FROM outbox_events WHERE event_id = ?
                        """)
                .param(eventId)
                .query()
                .singleRow();
    }

    private static JdbcClient jdbc() {
        return JdbcClient.create(
                new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
    }
}
