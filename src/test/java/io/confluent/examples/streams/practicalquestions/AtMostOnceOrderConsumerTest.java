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

class AtMostOnceOrderConsumerTest {

    private static final String TOPIC = "orders";

    private MockConsumer<String, String> newAssignedConsumer(TopicPartition tp) {
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(tp));
        consumer.updateBeginningOffsets(Map.of(tp, 0L));
        return consumer;
    }

    @Test
    void shouldCommitOffsetsBeforeProcessingRecords() {
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        MockConsumer<String, String> consumer = newAssignedConsumer(tp);

        List<Long> offsetsAtHandlerTime = new ArrayList<>();
        AtMostOnceOrderConsumer app = new AtMostOnceOrderConsumer(
                consumer,
                record -> {
                    // En el momento de procesar el registro, el offset del lote ya está confirmado.
                    assertEquals(2L, consumer.committed(tp).offset());
                    offsetsAtHandlerTime.add(record.offset());
                },
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "ABC", "ES"));
        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "DEF", "PT"));

        int processed = app.pollOnce();

        assertEquals(2, processed);
        assertEquals(List.of(0L, 1L), offsetsAtHandlerTime);
        assertEquals(2L, consumer.committed(tp).offset());
    }

    @Test
    void shouldKeepCommittedOffsetsEvenWhenProcessingFails() {
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        MockConsumer<String, String> consumer = newAssignedConsumer(tp);

        AtomicInteger attempts = new AtomicInteger();
        AtMostOnceOrderConsumer app = new AtMostOnceOrderConsumer(
                consumer,
                record -> {
                    if (attempts.incrementAndGet() == 2) {
                        throw new IllegalStateException("Simulated crash after commit");
                    }
                },
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "ABC", "ES"));
        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, "DEF", "PT"));

        assertThrows(IllegalStateException.class, app::pollOnce);
        // El offset 2 ya quedó confirmado: ante un reintento el registro 1 se perdería.
        assertEquals(2L, consumer.committed(tp).offset());
    }

    @Test
    void shouldNotProcessRecordsWhenCommitFails() {
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
            @Override
            public void commitSync() {
                throw new CommitFailedException();
            }
        };
        consumer.assign(List.of(tp));
        consumer.updateBeginningOffsets(Map.of(tp, 0L));

        AtomicInteger handled = new AtomicInteger();
        AtMostOnceOrderConsumer app = new AtMostOnceOrderConsumer(
                consumer,
                record -> handled.incrementAndGet(),
                Duration.ofMillis(100)
        );

        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "ABC", "ES"));

        assertThrows(CommitFailedException.class, app::pollOnce);
        assertEquals(0, handled.get());
        assertNull(consumer.committed(tp));
    }
}