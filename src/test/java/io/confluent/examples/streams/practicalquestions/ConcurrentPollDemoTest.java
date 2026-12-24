package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.Test;

import java.time.Duration;
import java.util.ConcurrentModificationException;
import java.util.Properties;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class ConcurrentPollDemoTest {

    @Test
    public void concurrentPollOnSameConsumerThrowsConcurrentModificationException() throws Exception {
        Properties props = ConcurrentPollDemo.defaultProperties("localhost:9092", "concurrent-poll-test");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            Throwable caught = ConcurrentPollDemo.runConcurrentPoll(
                    consumer,
                    "test-topic",
                    Duration.ofMillis(200),
                    10
            );

            assertNotNull("Se esperaba una excepción por acceso concurrente a KafkaConsumer", caught);
            assertTrue(
                    "Se esperaba ConcurrentModificationException pero fue: " + caught,
                    caught instanceof ConcurrentModificationException
            );
        }
    }
}