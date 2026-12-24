package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class NonExistentPartitionConsumerExampleTest {

    @Test(expected = KafkaException.class)
    public void shouldThrowExceptionAndStopWhenPollFailsOnNonExistentPartition() {
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);

        TopicPartition existing = new TopicPartition("prueba", 0);
        TopicPartition nonExistent = new TopicPartition("prueba", 999);
        List<TopicPartition> assigned = Arrays.asList(existing, nonExistent);

        Map<TopicPartition, Long> beginningOffsets = new HashMap<>();
        beginningOffsets.put(existing, 0L);
        beginningOffsets.put(nonExistent, 0L);
        consumer.updateBeginningOffsets(beginningOffsets);

        // Simula el fallo del broker/fetch asociado a una partición inexistente
        consumer.setPollException(
                new UnknownTopicOrPartitionException("This server does not host this topic-partition.")
        );

        NonExistentPartitionConsumerExample.consumeOnce(consumer, assigned, Duration.ofMillis(100));
    }

    @Test
    public void shouldProcessRecordsWhenAssignedPartitionsExist() {
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);

        TopicPartition existing = new TopicPartition("prueba", 0);
        consumer.updateBeginningOffsets(Collections.singletonMap(existing, 0L));

        consumer.schedulePollTask(() -> consumer.addRecord(
                new ConsumerRecord<>("prueba", 0, 0L, "k1", "v1")
        ));

        int processed = NonExistentPartitionConsumerExample.consumeOnce(
                consumer,
                Collections.singletonList(existing),
                Duration.ofMillis(100)
        );

        assertEquals(1, processed);
        assertTrue(consumer.assignment().contains(existing));
    }
}