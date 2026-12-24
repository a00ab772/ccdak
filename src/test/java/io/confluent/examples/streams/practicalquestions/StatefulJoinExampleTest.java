package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class StatefulJoinExampleTest {

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> ordersInput;
    private TestInputTopic<String, String> paymentsInput;
    private TestOutputTopic<String, String> matchedOutput;

    @Before
    public void setUp() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-join-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        driver = new TopologyTestDriver(StatefulJoinExample.buildTopology(), props);

        ordersInput = driver.createInputTopic(
                StatefulJoinExample.ORDERS_TOPIC,
                Serdes.String().serializer(),
                Serdes.String().serializer()
        );

        paymentsInput = driver.createInputTopic(
                StatefulJoinExample.PAYMENTS_TOPIC,
                Serdes.String().serializer(),
                Serdes.String().serializer()
        );

        matchedOutput = driver.createOutputTopic(
                StatefulJoinExample.MATCHED_TOPIC,
                Serdes.String().deserializer(),
                Serdes.String().deserializer()
        );
    }

    @After
    public void tearDown() {
        driver.close();
    }

    @Test
    public void shouldJoinOrderAndPaymentWithinWindowRegardlessOfArrivalOrder() {
        Instant baseTime = Instant.parse("2026-12-22T17:00:00Z");

        paymentsInput.pipeInput("ord-1", "PAID", baseTime);
        ordersInput.pipeInput("ord-1", "EUR:50", baseTime.plusSeconds(300));

        List<KeyValue<String, String>> results = matchedOutput.readKeyValuesToList();
        assertEquals(1, results.size());
        assertEquals("ord-1", results.get(0).key);
        assertEquals("EUR:50 | PAID", results.get(0).value);
    }

    @Test
    public void shouldNotEmitWhenPaymentIsOutsideJoinWindow() {
        Instant baseTime = Instant.parse("2026-12-22T17:00:00Z");

        ordersInput.pipeInput("ord-2", "EUR:120", baseTime);
        paymentsInput.pipeInput("ord-2", "PAID", baseTime.plusSeconds(900));

        assertTrue(matchedOutput.isEmpty());
    }
}