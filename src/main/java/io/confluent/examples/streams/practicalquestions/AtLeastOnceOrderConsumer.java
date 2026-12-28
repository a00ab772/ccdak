package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class AtLeastOnceOrderConsumer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AtLeastOnceOrderConsumer.class);

    @FunctionalInterface
    public interface RecordHandler<T> {
        void accept(T record);
    }

    private final Consumer<String, String> consumer;
    private final RecordHandler<ConsumerRecord<String, String>> recordHandler;
    private final Duration pollTimeout;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public AtLeastOnceOrderConsumer(Properties props,
                                    RecordHandler<ConsumerRecord<String, String>> recordHandler) {
        this(new KafkaConsumer<>(props), recordHandler, Duration.ofMillis(100));
    }

    public AtLeastOnceOrderConsumer(Consumer<String, String> consumer,
                                    RecordHandler<ConsumerRecord<String, String>> recordHandler,
                                    Duration pollTimeout) {
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        this.recordHandler = Objects.requireNonNull(recordHandler, "recordHandler must not be null");
        this.pollTimeout = Objects.requireNonNull(pollTimeout, "pollTimeout must not be null");
    }

    /**
     * Ejecuta un único ciclo de poll -> procesar -> commitSync (útil en tests y bucles controlados).
     */
    public int pollOnce() {
        ConsumerRecords<String, String> records = consumer.poll(pollTimeout);
        if (records == null || records.isEmpty()) {
            return 0;
        }

        int processed = 0;
        for (ConsumerRecord<String, String> record : records) {
            recordHandler.accept(record);
            processed++;
        }

        try {
            consumer.commitSync();
        } catch (CommitFailedException e) {
            log.error("commit failed after processing {} records", processed, e);
            throw e;
        }

        return processed;
    }

    public void runLoop() {
        running.set(true);
        try {
            while (running.get()) {
                pollOnce();
            }
        } catch (WakeupException e) {
            if (running.get()) {
                throw e;
            }
        } finally {
            close();
        }
    }

    public void subscribeAndRun(Collection<String> topics) {
        consumer.subscribe(topics);
        runLoop();
    }

    public void shutdown() {
        running.set(false);
        consumer.wakeup();
    }

    @Override
    public void close() {
        consumer.close();
    }

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "orders-at-least-once-group");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");

        AtLeastOnceOrderConsumer app = new AtLeastOnceOrderConsumer(props, record ->
                System.out.printf("topic=%s partition=%d offset=%d key=%s value=%s%n",
                        record.topic(), record.partition(), record.offset(), record.key(), record.value())
        );

        Runtime.getRuntime().addShutdownHook(new Thread(app::shutdown));

        app.subscribeAndRun(List.of("orders"));
    }
}