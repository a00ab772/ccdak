package io.confluent.examples.streams.practicalquestions;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class KafkaStreamsScalingSimulator {

    /**
     * Simula el reparto de particiones de un topic de Kafka Streams
     * entre las instancias activas que comparten el mismo application.id.
     */
    public Map<String, List<Integer>> assignPartitions(int numPartitions, int numInstances) {
        if (numPartitions <= 0) {
            throw new IllegalArgumentException("El topic debe tener al menos 1 partición.");
        }
        if (numInstances <= 0) {
            throw new IllegalArgumentException("Debe haber al menos 1 instancia de Kafka Streams.");
        }

        Map<String, List<Integer>> assignment = new LinkedHashMap<>();
        for (int i = 0; i < numInstances; i++) {
            assignment.put("streams-instance-" + i, new ArrayList<>());
        }

        for (int partition = 0; partition < numPartitions; partition++) {
            int instanceIndex = partition % numInstances;
            assignment.get("streams-instance-" + instanceIndex).add(partition);
        }

        return assignment;
    }

    public int countActiveInstances(Map<String, List<Integer>> assignment) {
        int active = 0;
        for (List<Integer> partitions : assignment.values()) {
            if (!partitions.isEmpty()) {
                active++;
            }
        }
        return active;
    }
}