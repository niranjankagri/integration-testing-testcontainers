package com.niranjankagri.orders.events;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Publishes committed outbox rows and marks them only after Kafka acknowledges each send. */
@Component
public class OrderOutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OrderOutboxRelay.class);
    private static final int BATCH_SIZE = 50;
    private static final long SEND_TIMEOUT_SECONDS = 10;

    /**
     * Errors about the record itself: sending it again can never work. Everything else (Kafka down, a timeout, a
     * leader change, missing permissions) is retried, because it affects every event and passes once fixed; parking
     * would only move the whole queue aside.
     */
    private static final List<Class<? extends Throwable>> REFUSED_FOR_GOOD = List.of(
            RecordTooLargeException.class,
            RecordBatchTooLargeException.class,
            InvalidTopicException.class,
            InvalidRecordException.class);

    private final OutboxEventStore outbox;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxMetrics metrics;
    private final int claimLeaseSeconds;

    /**
     * The claim lease is how long a relay owns an event; after a crash, another relay takes the event over once it
     * expires. It must be longer than a send can take (SEND_TIMEOUT_SECONDS), or a slow send could lose its claim.
     */
    public OrderOutboxRelay(
            OutboxEventStore outbox,
            KafkaTemplate<String, String> kafka,
            OutboxMetrics metrics,
            @Value("${orders.outbox.claim-lease-seconds:30}") int claimLeaseSeconds) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.metrics = metrics;
        this.claimLeaseSeconds = claimLeaseSeconds;
    }

    /**
     * Claims one aggregate event at a time. A retryable failure stops the batch (a later poll tries the same event
     * again, which keeps per-order order); an event Kafka refuses for good is parked and the batch goes on, so it
     * cannot hold back other orders.
     */
    @Scheduled(fixedDelayString = "${orders.outbox.poll-interval-ms:500}")
    void publishPending() {
        for (int sent = 0; sent < BATCH_SIZE; sent++) {
            UUID claimToken = UUID.randomUUID();
            var claimed = outbox.claimPending(1, claimToken, claimLeaseSeconds);
            if (claimed.isEmpty()) {
                return;
            }
            OutboxEvent event = claimed.getFirst();
            try {
                kafka.send(event.topic(), Long.toString(event.aggregateId()), event.payload())
                        .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (!outbox.markPublished(event.eventId(), claimToken)) {
                    log.warn("Outbox event {} was acknowledged after its lease was lost", event.eventId());
                    return;
                }
                metrics.published();
            } catch (InterruptedException interrupted) {
                releaseClaim(claimToken);
                Thread.currentThread().interrupt();
                return;
            } catch (Exception failure) {
                if (refusedForGood(failure)) {
                    park(event, claimToken, failure);
                    continue;
                }
                // Leave the row pending. A later poll retries with the same event id, so consumers can deduplicate
                // the rare case where Kafka accepted the message but the database update did not commit.
                log.warn("Outbox event {} was not marked published; it will be retried", event.eventId(), failure);
                metrics.publishFailed();
                releaseClaim(claimToken);
                return;
            }
        }
    }

    /** True if the failure, or one of its causes, says Kafka will never accept this record. */
    static boolean refusedForGood(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            for (Class<? extends Throwable> type : REFUSED_FOR_GOOD) {
                if (type.isInstance(cause)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Takes the event out of the queue with its error, so an operator can fix and requeue it. */
    private void park(OutboxEvent event, UUID claimToken, Exception failure) {
        if (outbox.park(event.eventId(), claimToken, rootCause(failure).toString())) {
            metrics.parked();
            log.error("Outbox event {} of order {} was parked: Kafka refuses it for good. Later events of this order"
                    + " wait for it; see docs/outbox-failures.md", event.eventId(), event.aggregateId(), failure);
        } else {
            log.warn("Outbox event {} could not be parked: its lease was lost", event.eventId());
        }
    }

    private static Throwable rootCause(Throwable failure) {
        Throwable cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    /** Best-effort release; an un-released claim becomes available when its lease expires. */
    private void releaseClaim(UUID claimToken) {
        try {
            outbox.releaseClaim(claimToken);
        } catch (Exception failure) {
            log.warn("Could not release outbox claim {}; its lease will expire", claimToken, failure);
        }
    }
}
