package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.ValueJoiner;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class StatefulJoinExample {

    public static final String ORDERS_TOPIC = "orders";
    public static final String PAYMENTS_TOPIC = "payments";
    public static final String MATCHED_TOPIC = "matched-orders";

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> orders = builder.stream(
                ORDERS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        KStream<String, String> payments = builder.stream(
                PAYMENTS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        ValueJoiner<String, String, String> joiner =
                (order, payment) -> order + " | " + payment;

        KStream<String, String> joined = orders.join(
                payments,
                joiner,
                JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(10)),
                StreamJoined.with(Serdes.String(), Serdes.String(), Serdes.String())
                        .withStoreName("orders-payments-join-store")
        );

        joined.to(MATCHED_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        return builder.build();
    }

    public static Properties defaultProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "stateful-join-example");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        return props;
    }

    public static void main(String[] args) {
        String bootstrapServers = args.length > 0 ? args[0] : "localhost:9092";
        Topology topology = buildTopology();
        KafkaStreams streams = new KafkaStreams(topology, defaultProperties(bootstrapServers));

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            latch.countDown();
        }));

        streams.start();
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}