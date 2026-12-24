package io.confluent.examples.streams.practicalquestions;

import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class KafkaStreamsScalingSimulatorTest {

    private KafkaStreamsScalingSimulator simulator;

    @Before
    public void setUp() {
        simulator = new KafkaStreamsScalingSimulator();
    }

    @Test
    public void positiveCase_scalingUpDistributesLoadAcrossInstances() {
        int numPartitions = 4;

        // Hora valle: 1 instancia procesa las 4 particiones
        Map<String, List<Integer>> offPeak = simulator.assignPartitions(numPartitions, 1);
        assertEquals(1, simulator.countActiveInstances(offPeak));
        assertEquals(4, offPeak.get("streams-instance-0").size());

        // Hora punta: escalamos a 4 instancias (1 partición por instancia)
        Map<String, List<Integer>> peak = simulator.assignPartitions(numPartitions, 4);
        assertEquals(4, simulator.countActiveInstances(peak));
        assertEquals(List.of(0), peak.get("streams-instance-0"));
        assertEquals(List.of(1), peak.get("streams-instance-1"));
        assertEquals(List.of(2), peak.get("streams-instance-2"));
        assertEquals(List.of(3), peak.get("streams-instance-3"));
    }

    @Test
    public void negativeCase_scalingBeyondPartitionCountLeavesExtraInstancesIdle() {
        int numPartitions = 4;

        // Intentar escalar a 6 instancias con solo 4 particiones
        Map<String, List<Integer>> overScaled = simulator.assignPartitions(numPartitions, 6);

        // Solo 4 instancias reciben trabajo real
        assertEquals(4, simulator.countActiveInstances(overScaled));
        // Las 2 instancias sobrantes quedan ociosas
        assertTrue(overScaled.get("streams-instance-4").isEmpty());
        assertTrue(overScaled.get("streams-instance-5").isEmpty());
    }
}