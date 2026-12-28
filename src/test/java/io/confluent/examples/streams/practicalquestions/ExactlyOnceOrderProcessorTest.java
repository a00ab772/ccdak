package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExactlyOnceOrderProcessorTest {

    private static final String INPUT_TOPIC = "orders";
    private static final String OUTPUT_TOPIC = "orders-enriched";
    private static final String GROUP_ID = "orders-eos-group";

    private MockConsumer<String, String> newConsumer(TopicPartition tp) {
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
            @Override
            public ConsumerGroupMetadata groupMetadata() {
                return new ConsumerGroupMetadata(GROUP_ID, 1, "member-1", Optional.empty());
            }
        };
        consumer.assign(List.of(tp));
        consumer.updateBeginningOffsets(Map.of(tp, 0L));
        return consumer;
    }

    private MockProducer<String, String> newProducer() {
        return new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());
    }

    @Test
    void shouldProduceAndCommitOffsetsInsideSingleTransaction() {
        TopicPartition tp = new TopicPartition(INPUT_TOPIC, 0);
        MockConsumer<String, String> consumer = newConsumer(tp);
        MockProducer<String, String> producer = newProducer();

        ExactlyOnceOrderProcessor processor = new ExactlyOnceOrderProcessor(
                consumer,
                producer,
                GROUP_ID,
                OUTPUT_TOPIC,
                record -> record.value().toUpperCase(),
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(INPUT_TOPIC, 0, 0L, "ABC", "order-1"));
        consumer.addRecord(new ConsumerRecord<>(INPUT_TOPIC, 0, 1L, "DEF", "order-2"));

        int processed = processor.pollAndProcessOnce();

        assertEquals(2, processed);
        assertTrue(producer.transactionInitialized());
        assertTrue(producer.transactionCommitted());
        assertFalse(producer.transactionAborted());
        assertEquals(2, producer.history().size());
        assertEquals("ORDER-1", producer.history().get(0).value());
        assertEquals("ORDER-2", producer.history().get(1).value());

        assertTrue(producer.sentOffsets());

        var offsetsHistory = producer.consumerGroupOffsetsHistory();
        assertFalse(offsetsHistory.isEmpty());

        Map<TopicPartition, OffsetAndMetadata> sentOffsets = offsetsHistory.get(0).get(GROUP_ID);
        assertEquals(2L, sentOffsets.get(tp).offset());
    }

    @Test
    void shouldAbortTransactionAndNotCommitWhenTransformationFails() {
        TopicPartition tp = new TopicPartition(INPUT_TOPIC, 0);
        MockConsumer<String, String> consumer = newConsumer(tp);
        MockProducer<String, String> producer = newProducer();

        ExactlyOnceOrderProcessor processor = new ExactlyOnceOrderProcessor(
                consumer,
                producer,
                GROUP_ID,
                OUTPUT_TOPIC,
                record -> {
                    if (record.offset() == 1L) {
                        throw new IllegalStateException("Boom on second record");
                    }
                    return record.value().toUpperCase();
                },
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(INPUT_TOPIC, 0, 0L, "ABC", "order-1"));
        consumer.addRecord(new ConsumerRecord<>(INPUT_TOPIC, 0, 1L, "DEF", "order-2"));

        assertThrows(IllegalStateException.class, processor::pollAndProcessOnce);
        assertTrue(producer.transactionAborted());
        assertFalse(producer.transactionCommitted());
        assertFalse(producer.sentOffsets());
        assertTrue(producer.consumerGroupOffsetsHistory().isEmpty());
    }
}