package com.niranjankagri.orders.events;

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.InputStream;
import java.util.stream.Collectors;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns a message into a payment event, if it matches the schema. The schema comes first, because the JSON library
 * alone converts instead of refusing: the number 0 becomes the first result, SUCCEEDED, and order 12.7 becomes 12.
 */
@Component
public class PaymentEventReader {

    /** The newest version; it accepts the events of every earlier one (EventSchemasTest). */
    static final String SCHEMA = "schemas/payment-completed/v2.json";

    private final JsonMapper json;
    private final Schema schema;

    public PaymentEventReader(JsonMapper json) throws IOException {
        this.json = json;
        try (InputStream source = new ClassPathResource(SCHEMA).getInputStream()) {
            this.schema = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
                    .getSchema(json.readTree(source));
        }
    }

    /**
     * Reads one event. Throws a JacksonException if the message is not JSON, also if a field occurs twice (which of
     * the two counts?), and an InvalidEventException if it breaks the schema. Neither is retried.
     */
    public PaymentCompleted read(String message) {
        JsonNode event = json.reader()
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .readTree(message);
        String problems = schema.validate(event).stream()
                .map(PaymentEventReader::describe)
                .sorted()
                .collect(Collectors.joining("; "));
        if (!problems.isEmpty()) {
            throw new PaymentListener.InvalidEventException(problems + ": " + message);
        }
        return json.treeToValue(event, PaymentCompleted.class);
    }

    /** For example "/result does not have a value in the enumeration". */
    private static String describe(Error error) {
        return (error.getInstanceLocation() + " " + error.getMessage()).strip();
    }
}
