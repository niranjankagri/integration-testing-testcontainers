package com.niranjankagri.orders.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The event schemas in src/main/resources/schemas, one folder per event: old and new versions must work together. */
class EventSchemasTest {

    private static final Path SCHEMAS = Path.of("src/main/resources/schemas");
    private static final String ID = "\"eventId\": \"6f1c2c1e-0000-4000-8000-000000000001\", ";

    private final JsonMapper json = JsonMapper.builder().build();

    /** A producer that has not been updated yet keeps working: the newest schema reads every older event. */
    @Test
    void theNewestPaymentSchemaReadsEveryOlderEvent() throws IOException {
        List<JsonNode> versions = versions("payment-completed");
        JsonNode newest = versions.getLast();

        assertThat(versions).allSatisfy(older ->
                assertThat(SchemaCompatibility.problems(newest, older)).isEmpty());
    }

    /** A consumer that has not been updated yet keeps working: every older schema reads the newest event. */
    @Test
    void everyOlderOrderSchemaReadsTheNewestEvent() throws IOException {
        List<JsonNode> versions = versions("order-placed");
        JsonNode newest = versions.getLast();

        assertThat(versions).allSatisfy(older ->
                assertThat(SchemaCompatibility.problems(older, newest)).isEmpty());
    }

    /** A folder for a new event must not go unchecked. */
    @Test
    void everyEventIsCheckedHere() throws IOException {
        try (Stream<Path> folders = Files.list(SCHEMAS)) {
            assertThat(folders.map(folder -> folder.getFileName().toString()))
                    .containsExactlyInAnyOrder("payment-completed", "order-placed");
        }
    }

    /** The service must not keep using an old version after a new one is added. */
    @Test
    void theServiceUsesTheNewestPaymentSchema() throws IOException {
        assertThat(PaymentEventReader.SCHEMA)
                .isEqualTo("schemas/payment-completed/v" + versions("payment-completed").size() + ".json");
    }

    /** Version 1 events, version 2 events, and events from a later version with more fields. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
        "\"orderId\": 12, \"result\": \"SUCCEEDED\"                                    | SUCCEEDED |",
        "\"orderId\": 12, \"result\": \"FAILED\", \"version\": 3                       | FAILED    | 3",
        "\"orderId\": 12, \"result\": \"FAILED\", \"version\": null                    | FAILED    |",
        "\"orderId\": 12, \"result\": \"SUCCEEDED\", \"version\": 1, \"currency\": \"EUR\" | SUCCEEDED | 1",
    })
    void readsValidEvents(String fields, PaymentCompleted.Result result, Long version) throws IOException {
        PaymentCompleted expected = new PaymentCompleted(
                UUID.fromString("6f1c2c1e-0000-4000-8000-000000000001"), 12L, result, version);

        assertThat(new PaymentEventReader(json).read("{" + ID + fields + "}")).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{\"orderId\": 12, \"result\": \"SUCCEEDED\"}",
        "{\"eventId\": \"\", \"orderId\": 12, \"result\": \"SUCCEEDED\"}",
        "{\"eventId\": \"abc\", \"orderId\": 12, \"result\": \"SUCCEEDED\"}",
        "{" + ID + "\"result\": \"SUCCEEDED\"}",
        "{" + ID + "\"orderId\": null, \"result\": \"SUCCEEDED\"}",
        "{" + ID + "\"orderId\": \"12\", \"result\": \"SUCCEEDED\"}",
        "{" + ID + "\"orderId\": 12.7, \"result\": \"SUCCEEDED\"}",
        "{" + ID + "\"orderId\": 12}",
        "{" + ID + "\"orderId\": 12, \"result\": 0}",
        "{" + ID + "\"orderId\": 12, \"result\": \"succeeded\"}",
        "{" + ID + "\"orderId\": 12, \"result\": \"REFUNDED\"}",
        "{" + ID + "\"orderId\": 12, \"result\": \"SUCCEEDED\", \"version\": 0}",
        "{" + ID + "\"orderId\": 12, \"result\": \"SUCCEEDED\", \"version\": \"1\"}",
        "[]",
        "null",
    })
    void refusesInvalidEvents(String event) throws IOException {
        PaymentEventReader reader = new PaymentEventReader(json);

        assertThatThrownBy(() -> reader.read(event)).isInstanceOf(PaymentListener.InvalidEventException.class);
    }

    /** Whoever looks at the dead letter sees what is wrong with it. */
    @Test
    void theMessageNamesTheField() throws IOException {
        PaymentEventReader reader = new PaymentEventReader(json);

        assertThatThrownBy(() -> reader.read("{" + ID + "\"orderId\": 12, \"result\": \"REFUNDED\"}"))
                .hasMessageContaining("/result")
                .hasMessageContaining("SUCCEEDED")
                .hasMessageContaining("REFUNDED");
    }

    /** v1, v2, ... without a gap, oldest first. */
    private List<JsonNode> versions(String event) throws IOException {
        Path folder = SCHEMAS.resolve(event);
        List<String> names;
        try (Stream<Path> files = Files.list(folder)) {
            names = files.map(file -> file.getFileName().toString()).toList();
        }
        List<String> expected =
                IntStream.rangeClosed(1, names.size()).mapToObj(n -> "v" + n + ".json").toList();
        assertThat(names).containsExactlyInAnyOrderElementsOf(expected);
        return expected.stream().map(name -> json.readTree(folder.resolve(name))).toList();
    }
}
