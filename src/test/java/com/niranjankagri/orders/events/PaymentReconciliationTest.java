package com.niranjankagri.orders.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import tools.jackson.databind.json.JsonMapper;

/** What happens when the check itself fails; no containers. */
class PaymentReconciliationTest {

    /** A failed check must not look like a check that found nothing: its age keeps growing, which raises an alert. */
    @Test
    @SuppressWarnings("unchecked")
    void aFailingCheckShowsAsOld() {
        Instant start = Instant.parse("2026-01-01T00:00:00Z");
        Clock clock = mock(Clock.class);
        when(clock.instant()).thenReturn(start);
        ConsumerFactory<String, String> consumers = mock(ConsumerFactory.class);
        when(consumers.createConsumer(any(), any(), any(), any())).thenThrow(new KafkaException("broker unreachable"));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PaymentReconciliation reconciliation = new PaymentReconciliation(
                consumers, mock(JdbcClient.class), JsonMapper.builder().build(), clock, registry, "group");

        when(clock.instant()).thenReturn(start.plusSeconds(7200));
        assertThatCode(reconciliation::run).doesNotThrowAnyException();

        assertThat(registry.get("orders.payment.reconciliation.age.seconds").gauge().value()).isEqualTo(7200);
    }
}
