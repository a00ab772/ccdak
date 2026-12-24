package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Properties;

public class StreamsPrefixDemo {

    public static final String DEFAULT_APP_ID = "demo-streams-app-v1";
    public static final String INPUT_TOPIC = "clicks-input";
    public static final String OUTPUT_TOPIC = "clicks-output";
    public static final String STORE_NAME = "clicks-store";

    public static void main(String[] args) {
        Properties props = defaultProperties(
                DEFAULT_APP_ID,
                "localhost:9092,localhost:9093,localhost:9094",
                "/tmp/kafka-streams-demo"
        );
        configureSaslPlain(props, "admin", "admin-secret");

        Topology topology = buildTopology();
        KafkaStreams streams = new KafkaStreams(topology, props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }

    public static Properties defaultProperties(String appId, String bootstrapServers, String stateDir) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        return props;
    }

    public static void configureSaslPlain(Properties props, String username, String password) {
        props.put("security.protocol", "SASL_PLAINTEXT");
        props.put("sasl.mechanism", "PLAIN");
        props.put(
                "sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                        + "username=\"" + username + "\" password=\"" + password + "\";"
        );
    }

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> source = builder.stream(StreamsPrefixDemo.INPUT_TOPIC);

        KTable<String, Long> counts = source
                .groupByKey()
                .count(Materialized.as(StreamsPrefixDemo.STORE_NAME));

        counts.toStream().to(
                StreamsPrefixDemo.OUTPUT_TOPIC,
                Produced.with(Serdes.String(), Serdes.Long())
        );

        return builder.build();
    }
}