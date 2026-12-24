package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class KafkaStreamsAutoscalerTest {

    private static final String TOPIC = "user-activities";

    private Cluster clusterMock;
    private KafkaStreamsScalingSimulator simulator;

    @Before
    public void setUp() {
        simulator = new KafkaStreamsScalingSimulator();
        clusterMock = mock(Cluster.class);

        Node node = new Node(0, "localhost", 9092);
        Node[] replicas = new Node[]{node};
        List<PartitionInfo> fourPartitions = List.of(
                new PartitionInfo(TOPIC, 0, node, replicas, replicas),
                new PartitionInfo(TOPIC, 1, node, replicas, replicas),
                new PartitionInfo(TOPIC, 2, node, replicas, replicas),
                new PartitionInfo(TOPIC, 3, node, replicas, replicas)
        );

        when(clusterMock.partitionsForTopic(TOPIC)).thenReturn(fourPartitions);
    }

    @Test
    public void positiveCase_scalesUpAndDownUsingMockedClusterPartitions() {
        KafkaStreamsAutoscaler autoscaler = new KafkaStreamsAutoscaler(
                simulator, TOPIC, 1, 6, 100L, 1
        );

        // Sube la presión -> 4 instancias (techo por las 4 particiones del mock)
        Map<String, List<Integer>> peak = autoscaler.evaluatePressure(clusterMock, 400L);
        assertEquals(4, autoscaler.getCurrentInstances());
        assertEquals(4, simulator.countActiveInstances(peak));

        // Tick de cooldown -> mantiene 4
        autoscaler.evaluatePressure(clusterMock, 20L);
        assertEquals(4, autoscaler.getCurrentInstances());

        // Baja la presión tras cooldown -> vuelve a 1
        Map<String, List<Integer>> offPeak = autoscaler.evaluatePressure(clusterMock, 20L);
        assertEquals(1, autoscaler.getCurrentInstances());
        assertEquals(1, simulator.countActiveInstances(offPeak));
    }

    @Test
    public void negativeCase_throwsWhenMockedClusterHasNoPartitionsOrNegativeLag() {
        KafkaStreamsAutoscaler autoscaler = new KafkaStreamsAutoscaler(
                simulator, TOPIC, 1, 4, 100L, 0
        );

        when(clusterMock.partitionsForTopic(TOPIC)).thenReturn(Collections.emptyList());
        assertThrows(IllegalArgumentException.class, () -> autoscaler.evaluatePressure(clusterMock, 100L));

        Node node = new Node(0, "localhost", 9092);
        when(clusterMock.partitionsForTopic(TOPIC)).thenReturn(
                List.of(new PartitionInfo(TOPIC, 0, node, new Node[]{node}, new Node[]{node}))
        );
        assertThrows(IllegalArgumentException.class, () -> autoscaler.evaluatePressure(clusterMock, -5L));
    }
}