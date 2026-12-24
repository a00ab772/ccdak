package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.Test;

import java.io.FileInputStream;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class GlobalKTablePartitionVerificationTest {

    @Test
    public void topologyShouldNotInsertRepartitionNodeForGlobalKTableJoin() {
        Topology topology = GlobalKTableJoinExample.buildTopology();
        TopologyDescription description = topology.describe();

        Set<String> subtopologySourceTopics = description.subtopologies().stream()
                .flatMap(sub -> sub.nodes().stream())
                .filter(node -> node instanceof TopologyDescription.Source)
                .flatMap(node -> ((TopologyDescription.Source) node).topicSet().stream())
                .collect(Collectors.toSet());

        Set<String> globalSourceTopics = description.globalStores().stream()
                .map(globalStore -> globalStore.source().topicSet())
                .flatMap(Set::stream)
                .collect(Collectors.toSet());

        assertTrue(subtopologySourceTopics.contains(GlobalKTableJoinExample.ORDERS_TOPIC));
        assertTrue(globalSourceTopics.contains(GlobalKTableJoinExample.CUSTOMERS_TOPIC));

        boolean hasRepartitionProcessor = description.subtopologies().stream()
                .flatMap(sub -> sub.nodes().stream())
                .anyMatch(node -> node.name().contains("repartition"));

        assertFalse("GlobalKTable join no debe insertar nodos de repartition", hasRepartitionProcessor);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "verify-globalktable-topology");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
            TestInputTopic<String, String> customers = driver.createInputTopic(
                    GlobalKTableJoinExample.CUSTOMERS_TOPIC,
                    Serdes.String().serializer(),
                    Serdes.String().serializer()
            );
            TestInputTopic<String, String> orders = driver.createInputTopic(
                    GlobalKTableJoinExample.ORDERS_TOPIC,
                    Serdes.String().serializer(),
                    Serdes.String().serializer()
            );
            TestOutputTopic<String, String> output = driver.createOutputTopic(
                    GlobalKTableJoinExample.ENRICHED_TOPIC,
                    Serdes.String().deserializer(),
                    Serdes.String().deserializer()
            );

            customers.pipeInput("c-10", "Ana|VIP");
            orders.pipeInput("ord-1", "c-10:150EUR");

            List<KeyValue<String, String>> results = output.readKeyValuesToList();
            assertEquals(
                    Collections.singletonList(new KeyValue<>("ord-1", "c-10:150EUR -> Ana|VIP")),
                    results
            );
        }
    }

    /**
     * Verificación real contra el clúster (ejecutar pasando -Drun.cluster.integration=true).
     * Crea 'orders' con 6 particiones y 'customers' con 1 partición, comprueba el desajuste
     * vía AdminClient y arranca KafkaStreams para verificar que no exige co-particionamiento.
     */
    @Test
    public void clusterShouldAllowGlobalKTableJoinWithMismatchedPartitions() throws Exception {
        if (!Boolean.getBoolean("run.cluster.integration")) {
            return;
        }

        String bootstrap = System.getProperty("kafka.bootstrap", "localhost:9094");
        String clientConfigPath = System.getProperty("kafka.client.config", "");

        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        if (!clientConfigPath.isEmpty()) {
            try (InputStream in = new FileInputStream(clientConfigPath)) {
                adminProps.load(in);
            }
        }

        String ordersTopic = "orders-p6-" + System.currentTimeMillis();
        String customersTopic = "customers-p1-" + System.currentTimeMillis();
        String outputTopic = "orders-enriched-p6-" + System.currentTimeMillis();

        try (AdminClient admin = AdminClient.create(adminProps)) {
            List<NewTopic> topics = Arrays.asList(
                    new NewTopic(ordersTopic, 6, (short) 1),
                    new NewTopic(customersTopic, 1, (short) 1),
                    new NewTopic(outputTopic, 3, (short) 1)
            );
            admin.createTopics(topics).all().get(15, TimeUnit.SECONDS);

            Map<String, TopicDescription> described = admin
                    .describeTopics(TopicCollection.ofTopicNames(Arrays.asList(ordersTopic, customersTopic)))
                    .allTopicNames()
                    .get(15, TimeUnit.SECONDS);

            int ordersPartitions = described.get(ordersTopic).partitions().size();
            int customersPartitions = described.get(customersTopic).partitions().size();

            assertEquals(6, ordersPartitions);
            assertEquals(1, customersPartitions);
            assertNotEquals(ordersPartitions, customersPartitions);

            Topology topology = new StreamsBuilderWithCustomTopics().build(ordersTopic, customersTopic, outputTopic);

            Properties streamsProps = new Properties();
            streamsProps.putAll(adminProps);
            streamsProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            streamsProps.put(StreamsConfig.APPLICATION_ID_CONFIG, "verify-mismatch-" + System.currentTimeMillis());
            streamsProps.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
            streamsProps.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

            KafkaStreams streams = new KafkaStreams(topology, streamsProps);
            streams.start();
            try {
                Thread.sleep(3000);
                assertEquals(KafkaStreams.State.RUNNING, streams.state());
            } finally {
                streams.close();
                admin.deleteTopics(Arrays.asList(ordersTopic, customersTopic, outputTopic))
                        .all()
                        .get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static class StreamsBuilderWithCustomTopics {
        Topology build(String ordersTopic, String customersTopic, String outputTopic) {
            StreamsBuilder builder = new StreamsBuilder();
            GlobalKTable<String, String> customers = builder.globalTable(
                    customersTopic,
                    Consumed.with(Serdes.String(), Serdes.String())
            );
            KStream<String, String> orders = builder.stream(
                    ordersTopic,
                    Consumed.with(Serdes.String(), Serdes.String())
            );
            orders.join(
                    customers,
                    (orderId, orderValue) -> {
                        int idx = orderValue.indexOf(':');
                        return idx > 0 ? orderValue.substring(0, idx) : orderValue;
                    },
                    (orderValue, customerValue) -> orderValue + " -> " + customerValue
            ).to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));
            return builder.build();
        }
    }
}