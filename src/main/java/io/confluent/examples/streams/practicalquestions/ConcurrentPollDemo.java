package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

public class ConcurrentPollDemo {

    private static final String DEFAULT_TOPIC = "test-topic";
    private static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(500);
    private static final int DEFAULT_ATTEMPTS = 10;

    public static void main(String[] args) throws Exception {
        Properties props = defaultProperties("localhost:9092", "concurrent-poll-demo");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            Throwable error = runConcurrentPoll(consumer, DEFAULT_TOPIC, DEFAULT_POLL_TIMEOUT, DEFAULT_ATTEMPTS);
            if (error != null) {
                System.out.println(Thread.currentThread().getName()
                        + " -> " + error.getClass().getName() + ": " + error.getMessage());
            } else {
                System.out.println("poll() completado sin excepción");
            }
        }
    }

    public static Properties defaultProperties(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }

    public static Throwable runConcurrentPoll(
            KafkaConsumer<String, String> consumer,
            String topic,
            Duration pollTimeout,
            int maxAttempts
    ) throws InterruptedException {
        consumer.subscribe(Collections.singletonList(topic));

        AtomicReference<Throwable> caught = new AtomicReference<>();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int attempt = 0; attempt < maxAttempts && caught.get() == null; attempt++) {
                CountDownLatch startGate = new CountDownLatch(1);
                Callable<Void> task = () -> {
                    startGate.await();
                    consumer.poll(pollTimeout);
                    return null;
                };

                List<Future<Void>> futures = List.of(pool.submit(task), pool.submit(task));
                startGate.countDown();

                for (Future<Void> future : futures) {
                    try {
                        future.get(5, TimeUnit.SECONDS);
                    } catch (ExecutionException | TimeoutException e) {
                        caught.compareAndSet(null, e instanceof ExecutionException ? e.getCause() : e);
                    }
                }
            }
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        return caught.get();
    }
}