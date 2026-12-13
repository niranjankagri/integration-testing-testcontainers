package com.niranjankagri.orders.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.ExecutionException;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaProducerException;

/**
 * Which send failures park an outbox event. OutboxFailureTest covers one of each side with real Kafka (a too-large
 * record, Kafka paused); this unit test pins down the rest of the list without starting a container. Parking too
 * much is as bad as parking too little: during an outage it would move the whole queue aside.
 */
class OrderOutboxRelayTest {

    /** Errors about the record itself: sending it again can never work. */
    @Test
    void errorsAboutTheRecordItselfAreRefusedForGood() {
        assertThat(OrderOutboxRelay.refusedForGood(new RecordTooLargeException("2.5 MB"))).isTrue();
        assertThat(OrderOutboxRelay.refusedForGood(new RecordBatchTooLargeException("batch"))).isTrue();
        assertThat(OrderOutboxRelay.refusedForGood(new InvalidTopicException("bad topic"))).isTrue();
        assertThat(OrderOutboxRelay.refusedForGood(new InvalidRecordException("bad record"))).isTrue();
    }

    /** Spring and the future wrap Kafka's error: the cause chain decides. */
    @Test
    void theCauseChainIsSearched() {
        Exception wrapped = new ExecutionException(
                new KafkaProducerException(null, "send failed", new RecordTooLargeException("2.5 MB")));
        assertThat(OrderOutboxRelay.refusedForGood(wrapped)).isTrue();
    }

    /** Kafka down, slow or moving partitions, or a permission problem: every event is affected, so retry. */
    @Test
    void failuresThatPassOnceKafkaIsFixedAreRetried() {
        assertThat(OrderOutboxRelay.refusedForGood(new java.util.concurrent.TimeoutException())).isFalse();
        assertThat(OrderOutboxRelay.refusedForGood(new TimeoutException("no acknowledgement"))).isFalse();
        assertThat(OrderOutboxRelay.refusedForGood(new NetworkException("connection lost"))).isFalse();
        assertThat(OrderOutboxRelay.refusedForGood(new NotLeaderOrFollowerException("leader moved"))).isFalse();
        assertThat(OrderOutboxRelay.refusedForGood(new AuthorizationException("no write permission"))).isFalse();
        assertThat(OrderOutboxRelay.refusedForGood(new ExecutionException(new IllegalStateException("closed"))))
                .isFalse();
    }
}
