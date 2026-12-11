package com.niranjankagri.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.niranjankagri.orders.events.DeadLetterTool;
import com.niranjankagri.orders.events.Topics;
import com.niranjankagri.orders.order.OrderRepository;
import com.niranjankagri.orders.order.OrderStatus;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

/** The tool that sends dead-lettered events through the service again, with real dead letters. */
@IntegrationTest
class DeadLetterReplayTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    KafkaContainer kafkaContainer;

    @Autowired
    OrderRepository orders;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    MeterRegistry metrics;

    @TempDir
    Path folder;

    private final long orderId = ThreadLocalRandom.current().nextLong(10_000_000_000L, 1_000_000_000_000L);
    private final UUID eventId = UUID.randomUUID();
    private final String payment =
            "{\"eventId\": \"%s\", \"orderId\": %d, \"result\": \"SUCCEEDED\"}".formatted(eventId, orderId);

    private Path client;

    private record Run(int exitCode, String output) {}

    @BeforeEach
    void writeClientProperties() throws IOException {
        client = Files.writeString(
                folder.resolve("client.properties"), "bootstrap.servers=" + kafkaContainer.getBootstrapServers());
    }

    @Test
    void tc327_theListShowsWhereAndWhyAnEventFailed() {
        ConsumerRecord<String, String> dead = deadLetter(payment);

        Run list = tool("list");

        assertThat(list.exitCode()).isZero();
        assertThat(list.output().lines().toList()).containsSequence(
                list.output().lines().filter(line -> line.startsWith(position(dead) + " ")).findFirst().orElseThrow(),
                "    reason: No order " + orderId,
                "    event:  " + payment);
    }

    /** The order arrived after its payment was given up. Replaying twice by mistake changes nothing. */
    @Test
    void tc328_aReplayedPaymentPaysItsOrderOnce() {
        ConsumerRecord<String, String> dead = deadLetter(payment);
        placeOrder();
        double duplicates = outcomeCount("duplicate");

        try (KafkaProbe input = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED)) {
            assertThat(tool("replay", position(dead))).isEqualTo(
                    new Run(0, "Replayed " + position(dead) + System.lineSeparator()));
            awaitPaid();
            assertThat(tool("replay", position(dead)).exitCode()).isZero();

            assertThat(input.awaitRecords(r -> payment.equals(r.value()), 2)).allSatisfy(replayed -> {
                assertThat(replayed.key()).isEqualTo(dead.key());
                assertThat(replayed.partition()).isEqualTo(dead.partition());
                assertThat(new String(replayed.headers().lastHeader("replayed-from").value(), StandardCharsets.UTF_8))
                        .isEqualTo("payments.completed.DLT/" + position(dead));
            });
        }
        await().atMost(TIMEOUT).until(() -> outcomeCount("duplicate") == duplicates + 1);
        assertThat(orders.findById(orderId).orElseThrow().status()).isEqualTo(OrderStatus.PAID);
    }

    /** One event in the list would fail again: none is sent, so a person decides about all of them. */
    @Test
    void tc329_aReplayIsRefusedIfAnEventWouldFailAgain() {
        ConsumerRecord<String, String> good = deadLetter(payment);
        ConsumerRecord<String, String> bad = deadLetter(payment.replace("SUCCEEDED", "REFUNDED"));

        try (KafkaProbe input = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED)) {
            Run replay = tool("replay", position(good), position(bad));

            assertThat(replay.exitCode()).isEqualTo(1);
            assertThat(replay.output())
                    .contains("Refused " + position(bad))
                    .contains("/result")
                    .contains("Nothing was replayed");
            // Anything the tool sent would arrive before this record, which has the same key.
            kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(orderId), "the end");
            input.awaitRecord(r -> "the end".equals(r.value()));
            assertThat(input.seenValues()).containsExactly("the end");
        }
    }

    /** A wrong position or argument replays nothing, and the exit code says so to a script. */
    @ParameterizedTest
    @CsvSource({"0:999999999, 1", "99:0, 1", "0, 2", "a:b, 2", "0:-1, 2"})
    void tc330_aWrongPositionIsRefused(String position, int exitCode) {
        Run replay = tool("replay", position);

        assertThat(replay.exitCode()).isEqualTo(exitCode);
        assertThat(replay.output()).doesNotContain("Replayed");
    }

    private Run tool(String... command) {
        List<String> args = new ArrayList<>(List.of(client.toString()));
        args.addAll(List.of(command));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        int exitCode = DeadLetterTool.run(args, new PrintStream(output, true, StandardCharsets.UTF_8));
        return new Run(exitCode, output.toString(StandardCharsets.UTF_8));
    }

    /** Sends an event the service cannot process and waits until it is in the dead-letter topic. */
    private ConsumerRecord<String, String> deadLetter(String event) {
        try (KafkaProbe dlt = new KafkaProbe(kafkaContainer.getBootstrapServers(), Topics.PAYMENTS_COMPLETED_DLT)) {
            kafka.send(Topics.PAYMENTS_COMPLETED, String.valueOf(orderId), event);
            return dlt.awaitRecord(r -> event.equals(r.value()));
        }
    }

    private static String position(ConsumerRecord<String, String> record) {
        return record.partition() + ":" + record.offset();
    }

    private void placeOrder() {
        jdbc.sql("""
                        INSERT INTO orders (id, customer, sku, quantity, status, created_at)
                        OVERRIDING SYSTEM VALUE
                        VALUES (?, 'late-order', 'SKU-1', 1, 'PLACED', now())
                        """)
                .param(orderId)
                .update();
    }

    private void awaitPaid() {
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(orders.findById(orderId).orElseThrow().status()).isEqualTo(OrderStatus.PAID));
    }

    private double outcomeCount(String outcome) {
        var counter = metrics.find("orders.payment.events").tag("outcome", outcome).counter();
        return counter == null ? 0 : counter.count();
    }
}
