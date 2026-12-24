package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VipCustomerPartitionerTest {

    private static final String TOPIC = "orders";

    private VipCustomerPartitioner partitioner;
    private Cluster threePartitionCluster;

    @Before
    public void setUp() {
        partitioner = new VipCustomerPartitioner();
        Node node = new Node(0, "localhost", 9092);
        Node[] nodes = new Node[]{node};

        List<PartitionInfo> partitions = List.of(
                new PartitionInfo(TOPIC, 0, node, nodes, nodes),
                new PartitionInfo(TOPIC, 1, node, nodes, nodes),
                new PartitionInfo(TOPIC, 2, node, nodes, nodes)
        );

        threePartitionCluster = new Cluster(
                "local-cluster",
                List.of(node),
                partitions,
                Collections.emptySet(),
                Collections.emptySet()
        );
    }

    @After
    public void tearDown() {
        if (partitioner != null) {
            partitioner.close();
        }
    }

    @Test
    public void positiveCase_reservesPartitionZeroForVipCustomerAbc() {
        String key = "ABC";
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);

        int partition = partitioner.partition(
                TOPIC,
                key,
                keyBytes,
                "order-1",
                null,
                threePartitionCluster
        );

        assertEquals(VipCustomerPartitioner.VIP_PARTITION, partition);
    }

    @Test
    public void positiveCase_routesOtherCustomersToNonVipPartitions() {
        List<String> otherCustomers = List.of("CUST-1", "CUST-2", "CUST-3", "CUST-4", "XYZ");

        for (String customer : otherCustomers) {
            byte[] keyBytes = customer.getBytes(StandardCharsets.UTF_8);
            int partition = partitioner.partition(
                    TOPIC,
                    customer,
                    keyBytes,
                    "order-payload",
                    null,
                    threePartitionCluster
            );

            assertNotEquals(VipCustomerPartitioner.VIP_PARTITION, partition);
            assertTrue(partition >= 1 && partition < 3);
        }
    }

    @Test
    public void negativeCase_throwsWhenTopicHasNoPartitionsInClusterMetadata() {
        Node node = new Node(0, "localhost", 9092);
        Cluster emptyCluster = new Cluster(
                "local-cluster",
                List.of(node),
                Collections.emptyList(),
                Collections.emptySet(),
                Collections.emptySet()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> partitioner.partition(
                        TOPIC,
                        "ABC",
                        "ABC".getBytes(StandardCharsets.UTF_8),
                        "order-1",
                        null,
                        emptyCluster
                )
        );
    }
}