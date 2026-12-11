package com.niranjankagri.orders.events;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The compatibility check itself: a check that finds nothing proves nothing until it has found something. */
class SchemaCompatibilityTest {

    private final JsonMapper json = JsonMapper.builder().build();

    /** Each row is one field as the reader and as the writer declares it, and a part of the problem (or none). */
    @ParameterizedTest(name = "reader {0}, writer {1}: {2}")
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
        "{'type':'integer'}                  | {'type':'integer'}                      |",
        "{'type':['integer','null']}         | {'type':'integer'}                      |",
        "{'type':'number'}                   | {'type':'integer'}                      |",
        "{'type':'integer'}                  | {'type':['integer','null']}             | may send [null]",
        "{'type':'integer'}                  | {'type':'string'}                       | may send [string]",
        "{'type':'string','enum':['A','B']}  | {'type':'string','enum':['A']}          |",
        "{'type':'string','enum':['A']}      | {'type':'string','enum':['A','B']}      | does not know [B]",
        "{'type':'string','enum':['A']}      | {'type':'string'}                       | may send any value",
        "{'type':'integer','minimum':1}      | {'type':'integer','minimum':5}          |",
        "{'type':'integer','minimum':5}      | {'type':'integer','minimum':1}          | less than the reader's minimum",
        "{'type':'integer','minimum':5}      | {'type':'integer'}                      | less than the reader's minimum",
        "{'type':'string','pattern':'a'}     | {'type':'string','pattern':'a'}         |",
        "{'type':'string','pattern':'a'}     | {'type':'string'}                       | another pattern",
        "{'type':'integer','maximum':5}      | {'type':'integer'}                      | does not understand \"maximum\"",
        "{'type':'integer'}                  | {'type':'integer','oneOf':[]}           | does not understand \"oneOf\"",
        "{}                                  | {'type':'integer'}                      | needs a type",
    })
    void comparesOneField(String reader, String writer, String problem) {
        var problems = SchemaCompatibility.problems(event("", "'f':" + reader), event("", "'f':" + writer));

        if (problem == null) {
            assertThat(problems).isEmpty();
        } else {
            assertThat(problems).anyMatch(found -> found.contains(problem));
        }
    }

    /** The reader needs a field the writer may leave out: a problem in one direction only. */
    @Test
    void aNewRequiredFieldBreaksTheReader() {
        JsonNode without = event("'a'", "'a':{'type':'string'}");
        JsonNode with = event("'a','b'", "'a':{'type':'string'},'b':{'type':'string'}");

        assertThat(SchemaCompatibility.problems(with, without)).containsExactly(
                "b: the reader needs it, the writer may leave it out");
        assertThat(SchemaCompatibility.problems(without, with)).isEmpty();
    }

    private JsonNode event(String required, String properties) {
        return json.readTree("{'type':'object','required':[%s],'properties':{%s}}".formatted(required, properties)
                .replace('\'', '"'));
    }
}
