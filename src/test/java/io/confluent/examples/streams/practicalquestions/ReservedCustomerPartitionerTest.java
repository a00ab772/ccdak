package io.confluent.examples.streams.practicalquestions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.Test;

class ReservedCustomerPartitionerTest {

    private static final String TOPIC = "orders";

    private Cluster clusterWithPartitions(int count) {
        Node node = new Node(0, "localhost", 9092);
        List<PartitionInfo> infos =
                java.util.stream.IntStream.range(0, count)
                        .mapToObj(
                                p -> new PartitionInfo(TOPIC, p, node, new Node[] {node}, new Node[] {node}))
                        .toList();
        return new Cluster("cluster-1", List.of(node), infos, Set.of(), Set.of());
    }

    @Test
    void shouldAlwaysRouteReservedCustomerToPartitionZero() {
        ReservedCustomerPartitioner partitioner = new ReservedCustomerPartitioner();
        Cluster cluster = clusterWithPartitions(4);

        int p1 = partitioner.partition(TOPIC, "ABC", "ABC".getBytes(StandardCharsets.UTF_8), "o1", null, cluster);
        int p2 = partitioner.partition(TOPIC, "ABC", "ABC".getBytes(StandardCharsets.UTF_8), "o2", null, cluster);

        assertEquals(0, p1);
        assertEquals(0, p2);
    }

    @Test
    void shouldKeepOtherCustomersOutsideReservedPartitionAndDeterministic() {
        ReservedCustomerPartitioner partitioner = new ReservedCustomerPartitioner();
        Cluster cluster = clusterWithPartitions(4);

        byte[] keyBytes = "CUST-42".getBytes(StandardCharsets.UTF_8);
        int first = partitioner.partition(TOPIC, "CUST-42", keyBytes, "o1", null, cluster);
        int second = partitioner.partition(TOPIC, "CUST-42", keyBytes, "o2", null, cluster);

        assertNotEquals(0, first);
        assertTrue(first >= 1 && first < 4);
        assertEquals(first, second);
    }

    @Test
    void shouldHandleNullKeyWithinNonReservedPartitions() {
        ReservedCustomerPartitioner partitioner = new ReservedCustomerPartitioner();
        Cluster cluster = clusterWithPartitions(3);

        int p = partitioner.partition(TOPIC, null, null, "o1", null, cluster);

        assertTrue(p >= 1 && p < 3);
    }

    @Test
    void shouldFallbackToZeroWhenTopicHasSinglePartition() {
        ReservedCustomerPartitioner partitioner = new ReservedCustomerPartitioner();
        Cluster cluster = clusterWithPartitions(1);

        int p = partitioner.partition(TOPIC, "CUST-42", "CUST-42".getBytes(StandardCharsets.UTF_8), "o1", null, cluster);

        assertEquals(0, p);
    }

    @Test
    void shouldThrowWhenTopicHasNoPartitions() {
        ReservedCustomerPartitioner partitioner = new ReservedCustomerPartitioner();
        Cluster emptyCluster = Cluster.empty();

        assertThrows(
                IllegalStateException.class,
                () -> partitioner.partition(TOPIC, "ABC", null, "o1", null, emptyCluster));
    }
}