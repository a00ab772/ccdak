package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AtLeastOnceOrderConsumerTest {

    private static final String TOPIC = "orders";

    private MockConsumer<String, String> newAssignedConsumer(TopicPartition tp) {
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(tp));
        consumer.updateBeginningOffsets(Map.of(tp, 0L));
        return consumer;
    }

    @Test
    void shouldProcessAllRecordsBeforeCommittingOffsets() {
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        MockConsumer<String, String> consumer = newAssignedConsumer(tp);

        List<Long> processedOffsets = new ArrayList<>();
        AtLeastOnceOrderConsumer app = new AtLeastOnceOrderConsumer(
                consumer,
                record -> processedOffsets.add(record.offset()),
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "ABC", "order-1"));
        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "DEF", "order-2"));

        int processed = app.pollOnce();

        assertEquals(2, processed);
        assertEquals(List.of(0L, 1L), processedOffsets);
        assertEquals(2L, consumer.committed(tp).offset());
    }

    @Test
    void shouldNotCommitWhenProcessingThrowsException() {
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        MockConsumer<String, String> consumer = newAssignedConsumer(tp);

        AtomicInteger attempts = new AtomicInteger();
        AtLeastOnceOrderConsumer app = new AtLeastOnceOrderConsumer(
                consumer,
                record -> {
                    if (attempts.incrementAndGet() == 2) {
                        throw new IllegalStateException("Simulated downstream failure");
                    }
                },
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "ABC", "order-1"));
        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "DEF", "order-2"));

        assertThrows(IllegalStateException.class, app::pollOnce);
        assertNull(consumer.committed(tp));
    }

    @Test
    void shouldPropagateCommitFailedException() {
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
            @Override
            public void commitSync() {
                throw new CommitFailedException();
            }
        };
        consumer.assign(List.of(tp));
        consumer.updateBeginningOffsets(Map.of(tp, 0L));

        AtLeastOnceOrderConsumer app = new AtLeastOnceOrderConsumer(
                consumer,
                record -> { /* ok */ },
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "ABC", "order-1"));

        assertThrows(CommitFailedException.class, app::pollOnce);
    }
}