package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

public class ExactlyOnceOrderProcessor implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ExactlyOnceOrderProcessor.class);

    private final Consumer<String, String> consumer;
    private final Producer<String, String> producer;
    private final String consumerGroupId;
    private final String outputTopic;
    private final Function<ConsumerRecord<String, String>, String> transformer;
    private final Duration pollTimeout;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private boolean transactionsInitialized = false;

    public ExactlyOnceOrderProcessor(Properties consumerProps,
                                     Properties producerProps,
                                     String consumerGroupId,
                                     String outputTopic,
                                     Function<ConsumerRecord<String, String>, String> transformer) {
        this(
                new KafkaConsumer<>(consumerProps),
                new KafkaProducer<>(producerProps),
                consumerGroupId,
                outputTopic,
                transformer,
                Duration.ofMillis(100)
        );
    }

    public ExactlyOnceOrderProcessor(Consumer<String, String> consumer,
                                     Producer<String, String> producer,
                                     String consumerGroupId,
                                     String outputTopic,
                                     Function<ConsumerRecord<String, String>, String> transformer,
                                     Duration pollTimeout) {
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        this.producer = Objects.requireNonNull(producer, "producer must not be null");
        this.consumerGroupId = Objects.requireNonNull(consumerGroupId, "consumerGroupId must not be null");
        this.outputTopic = Objects.requireNonNull(outputTopic, "outputTopic must not be null");
        this.transformer = Objects.requireNonNull(transformer, "transformer must not be null");
        this.pollTimeout = Objects.requireNonNull(pollTimeout, "pollTimeout must not be null");
    }

    public void init() {
        if (!transactionsInitialized) {
            producer.initTransactions();
            transactionsInitialized = true;
        }
    }

    /**
     * Ejecuta un ciclo atómico: poll -> transformar/producir -> sendOffsetsToTransaction -> commitTransaction.
     */
    public int pollAndProcessOnce() {
        init();

        ConsumerRecords<String, String> records = consumer.poll(pollTimeout);
        if (records == null || records.isEmpty()) {
            return 0;
        }

        producer.beginTransaction();
        int processed = 0;

        try {
            Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();

            for (TopicPartition partition : records.partitions()) {
                List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);
                long maxOffset = -1L;

                for (ConsumerRecord<String, String> record : partitionRecords) {
                    String transformedValue = transformer.apply(record);
                    producer.send(new ProducerRecord<>(outputTopic, record.key(), transformedValue));
                    processed++;
                    if (record.offset() >= maxOffset) {
                        maxOffset = record.offset();
                    }
                }

                if (maxOffset >= 0L) {
                    offsetsToCommit.put(partition, new OffsetAndMetadata(maxOffset + 1L));
                }
            }

            ConsumerGroupMetadata groupMetadata = consumer.groupMetadata();
            producer.sendOffsetsToTransaction(offsetsToCommit, groupMetadata);
            producer.commitTransaction();
            return processed;
        } catch (ProducerFencedException | FencedInstanceIdException | OutOfOrderSequenceException | AuthorizationException e) {
            log.error("Fatal transactional error, closing processor", e);
            throw e;
        } catch (RuntimeException e) {
            log.warn("Transaction aborted after processing {} records", processed, e);
            producer.abortTransaction();
            throw e;
        }
    }

    public void runLoop() {
        running.set(true);
        try {
            init();
            while (running.get()) {
                pollAndProcessOnce();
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
        producer.close();
        consumer.close();
    }

    public static void main(String[] args) {
        String groupId = "orders-eos-group";

        Properties consumerProps = new Properties();
        consumerProps.put("bootstrap.servers", "localhost:9092");
        consumerProps.put("group.id", groupId);
        consumerProps.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put("enable.auto.commit", "false");
        consumerProps.put("isolation.level", "read_committed");
        consumerProps.put("auto.offset.reset", "earliest");

        Properties producerProps = new Properties();
        producerProps.put("bootstrap.servers", "localhost:9092");
        producerProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        producerProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        producerProps.put("enable.idempotence", "true");
        producerProps.put("transactional.id", "orders-eos-tx-1");

        ExactlyOnceOrderProcessor app = new ExactlyOnceOrderProcessor(
                consumerProps,
                producerProps,
                groupId,
                "orders-enriched",
                record -> record.value().toUpperCase()
        );

        Runtime.getRuntime().addShutdownHook(new Thread(app::shutdown));
        app.subscribeAndRun(List.of("orders"));
    }
}