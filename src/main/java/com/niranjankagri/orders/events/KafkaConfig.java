package com.niranjankagri.orders.events;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

/**
 * The topics this service uses and how a failing payment event is handled: retried, or sent to the dead-letter topic.
 */
@Configuration
public class KafkaConfig {

    /** Number of times a failing event is tried again before it goes to the dead-letter topic. */
    static final int RETRIES = 2;

    /** Time to notice a dead letter, fix the cause and replay it; Kafka's default is 7 days. */
    private static final Duration DEAD_LETTER_RETENTION = Duration.ofDays(30);

    /** Twice Kafka's default: a dead letter is its event plus headers about the failure, so it is always larger. */
    private static final int DEAD_LETTER_MAX_BYTES = 2 * 1024 * 1024;

    @Bean
    NewTopic ordersPlaced() {
        return TopicBuilder.name(Topics.ORDERS_PLACED).partitions(3).build();
    }

    @Bean
    NewTopic paymentsCompleted() {
        return TopicBuilder.name(Topics.PAYMENTS_COMPLETED).partitions(3).build();
    }

    /** Same partition count as the source topic: the recoverer keeps each record's partition. */
    @Bean
    NewTopic paymentsCompletedDlt() {
        return TopicBuilder.name(Topics.PAYMENTS_COMPLETED_DLT)
                .partitions(3)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(DEAD_LETTER_RETENTION.toMillis()))
                .config(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(DEAD_LETTER_MAX_BYTES))
                .build();
    }

    /**
     * A failing record is retried a few times, then published to the dead-letter topic and skipped, so one bad
     * message cannot block the partition ("poison pill"). Broken JSON and invalid events go there at once: retrying
     * cannot fix them.
     */
    @Bean
    CommonErrorHandler errorHandler(KafkaOperations<Object, Object> kafka, MeterRegistry metrics) {
        // From 0 on: an alert on an increase cannot see a counter that appears with its first failure already counted.
        List.of("delivery_failed", "dead_lettered", "recovery_failed").forEach(outcome -> counter(metrics, outcome));
        // The dead-letter topic is named explicitly: the framework's default name changed between Spring Kafka
        // versions (".DLT" before 4.0, "-dlt" since), and a silent rename would send failures where nobody looks.
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafka, (record, ex) -> new TopicPartition(Topics.PAYMENTS_COMPLETED_DLT, record.partition()));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(500, RETRIES));
        handler.addNotRetryableExceptions(JacksonException.class, PaymentListener.InvalidEventException.class);
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception exception, int deliveryAttempt) {
                counter(metrics, "delivery_failed").increment();
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception exception) {
                counter(metrics, "dead_lettered").increment();
            }

            @Override
            public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
                counter(metrics, "recovery_failed").increment();
            }
        });
        return handler;
    }

    /** Uses bounded labels so event data cannot create unbounded Prometheus time series. */
    private static Counter counter(MeterRegistry metrics, String outcome) {
        return metrics.counter("orders.payment.events", "outcome", outcome);
    }
}
