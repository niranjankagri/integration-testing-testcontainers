package com.niranjankagri.orders.events;

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.kafka.support.KafkaHeaders;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Lists dead-lettered payment events and sends chosen ones through the service again. Part of the service's jar, so it
 * judges an event with the same schema as the service, but it starts neither Spring nor the listener and needs no
 * database:
 *
 * <pre>
 * java -jar orderservice.jar dead-letters client.properties list
 * java -jar orderservice.jar dead-letters client.properties replay 1:0 1:4
 * </pre>
 *
 * See docs/dead-letter-replay.md.
 */
public final class DeadLetterTool {

    /** On a replayed record: where in the dead-letter topic it came from. */
    static final String REPLAYED_FROM = "replayed-from";

    private static final String USAGE = """
            dead-letters <client.properties> list
            dead-letters <client.properties> replay <partition>:<offset> ...""";
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(30);
    private static final int SHOWN_CHARACTERS = 500;

    private final Properties client;
    private final PrintStream out;

    private DeadLetterTool(Properties client, PrintStream out) {
        this.client = client;
        this.out = out;
    }

    /** Returns the exit code: 0 for success, 1 if something failed or was refused, 2 for wrong arguments. */
    public static int run(List<String> args, PrintStream out) {
        boolean list = args.size() == 2 && args.get(1).equals("list");
        boolean replay = args.size() > 2
                && args.get(1).equals("replay")
                && args.stream().skip(2).allMatch(position -> position.matches("\\d{1,9}:\\d{1,18}"));
        if (!list && !replay) {
            out.println(USAGE);
            return 2;
        }
        try {
            Properties client = new Properties();
            try (InputStream file = Files.newInputStream(Path.of(args.get(0)))) {
                client.load(file);
            }
            DeadLetterTool tool = new DeadLetterTool(client, out);
            return list ? tool.list() : tool.replay(positions(args.subList(2, args.size())));
        } catch (IOException | KafkaException | Failure failure) {
            out.println("Failed: " + failure.getMessage());
            return 1;
        }
    }

    /** Prints every dead-lettered event Kafka still keeps, and why it failed. */
    private int list() {
        int count = 0;
        try (KafkaConsumer<byte[], byte[]> consumer = consumer()) {
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions(consumer));
            consumer.assign(ends.keySet());
            consumer.seekToBeginning(ends.keySet());
            long lastRecord = System.nanoTime();
            while (ends.entrySet().stream().anyMatch(end -> consumer.position(end.getKey()) < end.getValue())) {
                var records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    print(record);
                    count++;
                }
                if (!records.isEmpty()) {
                    lastRecord = System.nanoTime();
                } else if (System.nanoTime() - lastRecord > READ_TIMEOUT.toNanos()) {
                    throw new Failure("no answer from Kafka for " + READ_TIMEOUT.toSeconds() + " seconds");
                }
            }
        }
        out.println(count + " dead-lettered events");
        return 0;
    }

    private void print(ConsumerRecord<byte[], byte[]> record) {
        var reason = record.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE);
        out.println(record.partition() + ":" + record.offset() + "  " + Instant.ofEpochMilli(record.timestamp())
                + "  key " + shown(record.key()));
        // Without the part Spring Kafka puts in front: it is the same for every event.
        out.println("    reason: " + shown(reason == null ? null : reason.value())
                .replaceFirst("^Listener method '.*?' threw exception; ", ""));
        out.println("    event:  " + shown(record.value()));
    }

    /** Sends the events again, all of them or none: if one would fail again, a person should look first. */
    private int replay(List<Position> positions) throws IOException {
        PaymentEventReader reader = new PaymentEventReader(JsonMapper.builder().build());
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        boolean refused = false;
        try (KafkaConsumer<byte[], byte[]> consumer = consumer()) {
            List<TopicPartition> partitions = partitions(consumer);
            for (Position position : positions) {
                ConsumerRecord<byte[], byte[]> record = fetch(consumer, partitions, position);
                try {
                    reader.read(text(record.value()));
                    records.add(record);
                } catch (JacksonException | PaymentListener.InvalidEventException invalid) {
                    out.println("Refused " + position + ", it would fail again: " + shown(bytes(invalid.getMessage())));
                    refused = true;
                }
            }
        }
        if (refused) {
            out.println("Nothing was replayed.");
            return 1;
        }
        try (KafkaProducer<byte[], byte[]> producer = producer()) {
            for (ConsumerRecord<byte[], byte[]> record : records) {
                send(producer, record);
            }
        }
        return 0;
    }

    private ConsumerRecord<byte[], byte[]> fetch(
            KafkaConsumer<byte[], byte[]> consumer, List<TopicPartition> partitions, Position position) {
        TopicPartition partition = new TopicPartition(Topics.PAYMENTS_COMPLETED_DLT, position.partition());
        if (!partitions.contains(partition)
                || position.offset() < consumer.beginningOffsets(List.of(partition)).get(partition)
                || position.offset() >= consumer.endOffsets(List.of(partition)).get(partition)) {
            throw new Failure("there is no dead-lettered event at " + position);
        }
        consumer.assign(List.of(partition));
        consumer.seek(partition, position.offset());
        long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                if (record.offset() == position.offset()) {
                    return record;
                }
            }
        }
        throw new Failure("the event at " + position + " could not be read");
    }

    /** The same key puts the event into the same partition as the order's other events. */
    private void send(KafkaProducer<byte[], byte[]> producer, ConsumerRecord<byte[], byte[]> dead) {
        Position position = new Position(dead.partition(), dead.offset());
        var record = new ProducerRecord<>(Topics.PAYMENTS_COMPLETED, dead.key(), dead.value());
        record.headers().add(REPLAYED_FROM, bytes(dead.topic() + "/" + position));
        try {
            producer.send(record).get();
        } catch (ExecutionException failure) {
            throw new Failure(position + " was not replayed: " + failure.getCause().getMessage());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new Failure("interrupted; " + position + " may have been replayed");
        }
        out.println("Replayed " + position);
    }

    /** Never commits and never joins a group: the tool cannot move the service's own position. */
    private KafkaConsumer<byte[], byte[]> consumer() {
        Properties settings = settings();
        settings.remove(ConsumerConfig.GROUP_ID_CONFIG);
        settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        settings.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        return new KafkaConsumer<>(settings, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    private KafkaProducer<byte[], byte[]> producer() {
        Properties settings = settings();
        settings.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(settings, new ByteArraySerializer(), new ByteArraySerializer());
    }

    private Properties settings() {
        Properties settings = new Properties();
        settings.putAll(client);
        return settings;
    }

    private static List<TopicPartition> partitions(KafkaConsumer<byte[], byte[]> consumer) {
        var found = consumer.partitionsFor(Topics.PAYMENTS_COMPLETED_DLT);
        if (found == null || found.isEmpty()) {
            throw new Failure("there is no topic " + Topics.PAYMENTS_COMPLETED_DLT);
        }
        return found.stream().map(info -> new TopicPartition(info.topic(), info.partition())).toList();
    }

    /** Oldest first, whatever the order on the command line, so the events of an order keep theirs. */
    private static List<Position> positions(List<String> args) {
        return args.stream()
                .map(arg -> arg.split(":"))
                .map(parts -> new Position(Integer.parseInt(parts[0]), Long.parseLong(parts[1])))
                .distinct()
                .sorted(Comparator.comparing(Position::partition).thenComparing(Position::offset))
                .toList();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** A record without a value reads as an empty one; neither is an event. */
    private static String text(byte[] value) {
        return value == null ? "" : new String(value, StandardCharsets.UTF_8);
    }

    /** Short and on one line; an event is foreign data, and control characters could change the terminal. */
    private static String shown(byte[] value) {
        if (value == null) {
            return "(none)";
        }
        String line = text(value).replaceAll("\\p{Cntrl}+", " ");
        return line.length() <= SHOWN_CHARACTERS ? line : line.substring(0, SHOWN_CHARACTERS) + "...";
    }

    private record Position(int partition, long offset) {
        @Override
        public String toString() {
            return partition + ":" + offset;
        }
    }

    private static class Failure extends RuntimeException {
        Failure(String message) {
            super(message);
        }
    }
}
