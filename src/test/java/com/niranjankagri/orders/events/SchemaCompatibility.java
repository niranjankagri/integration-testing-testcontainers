package com.niranjankagri.orders.events;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import tools.jackson.databind.JsonNode;

/**
 * Finds what a writer's schema allows that a reader's schema refuses. Who reads and who writes decides the direction:
 * for an event this service consumes, the new schema must read what old producers write; for an event it publishes,
 * old consumers must read what it writes now.
 *
 * It knows the keywords these schemas use. Any other keyword is a problem too: not understood must not look like
 * compatible.
 */
final class SchemaCompatibility {

    private static final Set<String> EVENT_KEYWORDS =
            Set.of("$schema", "title", "description", "type", "required", "properties");
    private static final Set<String> FIELD_KEYWORDS = Set.of("description", "type", "enum", "minimum", "pattern");

    private SchemaCompatibility() {}

    /** Every problem in words; empty if the reader understands everything the writer may send. */
    static List<String> problems(JsonNode reader, JsonNode writer) {
        List<String> problems = new ArrayList<>();
        for (JsonNode schema : List.of(reader, writer)) {
            checkKeywords(problems, "the event", schema, EVENT_KEYWORDS);
            schema.path("properties").properties()
                    .forEach(field -> checkKeywords(problems, field.getKey(), field.getValue(), FIELD_KEYWORDS));
        }
        compareTypes(problems, "the event", reader, writer);

        Set<String> alwaysSent = values(writer.path("required"));
        values(reader.path("required")).stream()
                .filter(field -> !alwaysSent.contains(field))
                .forEach(field -> problems.add(field + ": the reader needs it, the writer may leave it out"));

        // A field only one side declares is fine: unknown fields are ignored, and a missing one was checked above.
        reader.path("properties").properties().forEach(field -> {
            JsonNode written = writer.path("properties").get(field.getKey());
            if (written != null) {
                compareField(problems, field.getKey(), field.getValue(), written);
            }
        });
        return problems;
    }

    private static void compareField(List<String> problems, String name, JsonNode reader, JsonNode writer) {
        compareTypes(problems, name, reader, writer);
        if (reader.has("enum")) {
            Set<String> unknown = values(writer.path("enum"));
            unknown.removeAll(values(reader.get("enum")));
            if (!writer.has("enum")) {
                problems.add(name + ": the writer may send any value, the reader knows only some");
            } else if (!unknown.isEmpty()) {
                problems.add(name + ": the reader does not know " + unknown);
            }
        }
        if (reader.has("minimum")
                && (!writer.has("minimum") || writer.get("minimum").asDouble() < reader.get("minimum").asDouble())) {
            problems.add(name + ": the writer may send less than the reader's minimum");
        }
        if (reader.has("pattern") && !reader.get("pattern").equals(writer.get("pattern"))) {
            problems.add(name + ": the reader expects another pattern");
        }
    }

    private static void compareTypes(List<String> problems, String name, JsonNode reader, JsonNode writer) {
        Set<String> accepted = values(reader.path("type"));
        Set<String> refused = values(writer.path("type"));
        refused.removeAll(accepted);
        if (accepted.contains("number")) {
            refused.remove("integer");
        }
        if (!refused.isEmpty()) {
            problems.add(name + ": the writer may send " + refused + ", the reader accepts " + accepted);
        }
    }

    private static void checkKeywords(List<String> problems, String name, JsonNode schema, Set<String> known) {
        schema.propertyNames().stream()
                .filter(keyword -> !known.contains(keyword))
                .forEach(keyword -> problems.add(name + ": the check does not understand \"" + keyword + "\""));
        if (!schema.has("type")) {
            problems.add(name + ": the check needs a type");
        }
    }

    /** One text or a list of them, as a set. */
    private static Set<String> values(JsonNode node) {
        Set<String> values = new TreeSet<>();
        if (node.isArray()) {
            node.forEach(value -> values.add(value.asString()));
        } else if (node.isString()) {
            values.add(node.asString());
        }
        return values;
    }
}
