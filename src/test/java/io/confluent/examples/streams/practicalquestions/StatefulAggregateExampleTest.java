package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.WindowStore;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class StatefulAggregateExampleTest {

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> inputTopic;
    private TestOutputTopic<String, Long> outputTopic;

    @Before
    public void setUp() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-aggregate-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        driver = new TopologyTestDriver(StatefulAggregateExample.buildTopology(), props);

        inputTopic = driver.createInputTopic(
                StatefulAggregateExample.INPUT_TOPIC,
                Serdes.String().serializer(),
                Serdes.String().serializer()
        );

        outputTopic = driver.createOutputTopic(
                StatefulAggregateExample.OUTPUT_TOPIC,
                Serdes.String().deserializer(),
                Serdes.Long().deserializer()
        );
    }

    @After
    public void tearDown() {
        driver.close();
    }

    @Test
    public void shouldAccumulateCountsInStateStoreByKey() {
        Instant baseTime = Instant.parse("2026-12-22T17:00:00Z");

        inputTopic.pipeInput("u1", "home", baseTime);
        inputTopic.pipeInput("u1", "pricing", baseTime.plusSeconds(30));
        inputTopic.pipeInput("u2", "home", baseTime.plusSeconds(60));

        WindowStore<String, Long> store = driver.getWindowStore(StatefulAggregateExample.STORE_NAME);
        Map<String, Long> totals = new HashMap<>();

        try (KeyValueIterator<Windowed<String>, Long> iterator = store.fetchAll(Instant.EPOCH, baseTime.plusSeconds(300))) {
            while (iterator.hasNext()) {
                KeyValue<Windowed<String>, Long> entry = iterator.next();
                totals.put(entry.key.key(), entry.value);
            }
        }

        assertEquals(Long.valueOf(2L), totals.get("u1"));
        assertEquals(Long.valueOf(1L), totals.get("u2"));

        List<Long> emittedValues = outputTopic.readValuesToList();
        assertTrue(emittedValues.contains(2L));
        assertTrue(emittedValues.contains(1L));
    }
}