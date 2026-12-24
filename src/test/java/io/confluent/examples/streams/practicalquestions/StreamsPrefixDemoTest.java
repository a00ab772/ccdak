package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class StreamsPrefixDemoTest {

    @Test
    public void topologyUsesApplicationIdPrefixForChangelogAndCountsEvents() throws Exception {
        Path tempStateDir = Files.createTempDirectory("streams-prefix-test-");
        Properties props = StreamsPrefixDemo.defaultProperties(
                StreamsPrefixDemo.DEFAULT_APP_ID,
                "dummy:9092",
                tempStateDir.toString()
        );

        Topology topology = StreamsPrefixDemo.buildTopology();
        String description = topology.describe().toString();

        // Verifica que el topic interno changelog lleva el prefijo del application.id
        String expectedChangelog = StreamsPrefixDemo.DEFAULT_APP_ID
                + "-"
                + StreamsPrefixDemo.STORE_NAME
                + "-changelog";
        String expectedTopologyChangelog = StreamsPrefixDemo.STORE_NAME + "-changelog";
        assertTrue(
                "No se encontró el changelog en la topología: " + description,
                description.contains(expectedTopologyChangelog)
        );
        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
            TestInputTopic<String, String> input = driver.createInputTopic(
                    StreamsPrefixDemo.INPUT_TOPIC,
                    new StringSerializer(),
                    new StringSerializer()
            );
            TestOutputTopic<String, Long> output = driver.createOutputTopic(
                    StreamsPrefixDemo.OUTPUT_TOPIC,
                    Serdes.String().deserializer(),
                    new LongDeserializer()
            );

            input.pipeInput("user-1", "click");
            input.pipeInput("user-1", "click");
            input.pipeInput("user-2", "click");

            List<KeyValue<String, Long>> results = output.readKeyValuesToList();
            assertEquals(3, results.size());
            assertEquals(KeyValue.pair("user-1", 1L), results.get(0));
            assertEquals(KeyValue.pair("user-1", 2L), results.get(1));
            assertEquals(KeyValue.pair("user-2", 1L), results.get(2));

            assertNotNull(driver.getKeyValueStore(StreamsPrefixDemo.STORE_NAME));
            assertEquals(Long.valueOf(2L), driver.getKeyValueStore(StreamsPrefixDemo.STORE_NAME).get("user-1"));
        }
    }
}