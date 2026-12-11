package com.niranjankagri.orders.events;

import io.micrometer.core.instrument.MeterRegistry;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Compares the source with the target: every payment event Kafka says this service has finished must be in
 * processed_events or in the dead-letter topic. One that is in neither was lost, for example skipped by a wrong offset
 * reset. The consumer lag cannot show that: for Kafka a skipped event counts as done.
 */
@Component
public class PaymentReconciliation {

    /** Where a lost event is, so it can be replayed; eventId is null if the record has no readable id. */
    public record MissingEvent(int partition, long offset, UUID eventId) {}

    private record Position(int partition, long offset) {}

    private static final Logger log = LoggerFactory.getLogger(PaymentReconciliation.class);
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(60);
    private static final int BATCH_SIZE = 500;
    private static final int LOGGED_EVENTS = 20;

    private final ConsumerFactory<String, String> consumers;
    private final JdbcClient jdbc;
    private final JsonMapper json;
    private final Clock clock;
    private final String groupId;
    private final AtomicInteger missing = new AtomicInteger();
    private volatile Instant lastSuccess;

    public PaymentReconciliation(
            ConsumerFactory<String, String> consumers,
            JdbcClient jdbc,
            JsonMapper json,
            Clock clock,
            MeterRegistry registry,
            @Value("${spring.kafka.consumer.group-id}") String groupId) {
        this.consumers = consumers;
        this.jdbc = jdbc;
        this.json = json;
        this.clock = clock;
        this.groupId = groupId;
        this.lastSuccess = clock.instant();
        registry.gauge("orders.payment.events.missing", missing);
        // A check that fails must not look like a check that found nothing.
        registry.gauge("orders.payment.reconciliation.age.seconds", this, PaymentReconciliation::ageSeconds);
    }

    /** Runs the check and updates the metrics. After a failure the last result stays and its age keeps growing. */
    @Scheduled(
            initialDelayString = "${orders.payment.reconciliation.initial-delay-ms:60000}",
            fixedDelayString = "${orders.payment.reconciliation.interval-ms:3600000}")
    public void run() {
        try {
            List<MissingEvent> found = check();
            missing.set(found.size());
            lastSuccess = clock.instant();
            if (!found.isEmpty()) {
                log.error("{} payment events were finished without being processed, the first ones: {}",
                        found.size(), found.subList(0, Math.min(LOGGED_EVENTS, found.size())));
            }
        } catch (Exception failure) {
            log.warn("The payment reconciliation failed; the next run will retry", failure);
        }
    }

    /** Finds the lost events among everything Kafka still keeps. */
    public List<MissingEvent> check() {
        // The group's committed offsets say what is finished, so this consumer uses the group's name. It must never
        // commit: its own position would become the service's, and the events in between would be skipped.
        Properties settings = new Properties();
        settings.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        settings.setProperty(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        try (Consumer<String, String> consumer = consumers.createConsumer(groupId, null, "-reconciliation", settings)) {
            // First what is finished, then the results: an event finished in between cannot look lost.
            Map<TopicPartition, Long> finished = committed(consumer);
            Set<Position> deadLettered = deadLettered(consumer);

            List<MissingEvent> found = new ArrayList<>();
            List<MissingEvent> batch = new ArrayList<>();
            read(consumer, finished, record -> {
                if (!deadLettered.contains(new Position(record.partition(), record.offset()))) {
                    batch.add(new MissingEvent(record.partition(), record.offset(), eventId(record.value())));
                }
                if (batch.size() >= BATCH_SIZE) {
                    found.addAll(notProcessed(batch));
                    batch.clear();
                }
            });
            found.addAll(notProcessed(batch));
            return found;
        }
    }

    /** Per partition, the offset up to which the group is finished; a partition it never committed is left out. */
    private static Map<TopicPartition, Long> committed(Consumer<String, String> consumer) {
        return consumer.committed(Set.copyOf(partitions(consumer, Topics.PAYMENTS_COMPLETED))).entrySet().stream()
                .filter(entry -> entry.getValue() != null)
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> offset(entry.getValue())));
    }

    private static long offset(OffsetAndMetadata committed) {
        return committed.offset();
    }

    /** The original positions of the dead-lettered records, from the headers Spring Kafka adds. */
    private static Set<Position> deadLettered(Consumer<String, String> consumer) {
        Set<Position> positions = new HashSet<>();
        read(consumer, consumer.endOffsets(partitions(consumer, Topics.PAYMENTS_COMPLETED_DLT)), record -> {
            var partition = record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION);
            var offset = record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET);
            if (partition != null && offset != null) {
                positions.add(new Position(
                        ByteBuffer.wrap(partition.value()).getInt(), ByteBuffer.wrap(offset.value()).getLong()));
            }
        });
        return positions;
    }

    private static List<TopicPartition> partitions(Consumer<String, String> consumer, String topic) {
        return consumer.partitionsFor(topic).stream()
                .map(info -> new TopicPartition(topic, info.partition()))
                .toList();
    }

    /** Reads each partition from its beginning up to (not including) the given offset. */
    private static void read(
            Consumer<String, String> consumer,
            Map<TopicPartition, Long> until,
            java.util.function.Consumer<ConsumerRecord<String, String>> action) {
        if (until.isEmpty()) {
            return;
        }
        consumer.assign(until.keySet());
        consumer.seekToBeginning(until.keySet());
        long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
        while (until.entrySet().stream().anyMatch(entry -> consumer.position(entry.getKey()) < entry.getValue())) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Reading " + until.keySet() + " took longer than " + READ_TIMEOUT);
            }
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                if (record.offset() < until.get(new TopicPartition(record.topic(), record.partition()))) {
                    action.accept(record);
                }
            }
        }
    }

    private List<MissingEvent> notProcessed(List<MissingEvent> events) {
        List<UUID> ids = events.stream().map(MissingEvent::eventId).filter(Objects::nonNull).distinct().toList();
        if (ids.isEmpty()) {
            return List.copyOf(events);
        }
        Set<UUID> processed = Set.copyOf(jdbc.sql("SELECT event_id FROM processed_events WHERE event_id IN (:ids)")
                .param("ids", ids)
                .query(UUID.class)
                .list());
        return events.stream()
                .filter(event -> event.eventId() == null || !processed.contains(event.eventId()))
                .toList();
    }

    /** The event id, or null if the record cannot be read; such a record belongs in the dead-letter topic. */
    private UUID eventId(String value) {
        try {
            PaymentCompleted event = value == null ? null : json.readValue(value, PaymentCompleted.class);
            return event == null ? null : event.eventId();
        } catch (JacksonException unreadable) {
            return null;
        }
    }

    private double ageSeconds() {
        return Duration.between(lastSuccess, clock.instant()).toSeconds();
    }
}
