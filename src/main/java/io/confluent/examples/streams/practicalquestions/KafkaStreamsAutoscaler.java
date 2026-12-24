package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;

import java.util.List;
import java.util.Map;

public class KafkaStreamsAutoscaler {

    private final KafkaStreamsScalingSimulator simulator;
    private final String topic;
    private final int minInstances;
    private final int maxInstances;
    private final long targetLagPerInstance;
    private final int cooldownTicks;

    private int currentInstances;
    private int ticksSinceLastScale;

    public KafkaStreamsAutoscaler(
            KafkaStreamsScalingSimulator simulator,
            String topic,
            int minInstances,
            int maxInstances,
            long targetLagPerInstance,
            int cooldownTicks
    ) {
        if (simulator == null) {
            throw new IllegalArgumentException("simulator no puede ser null");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic no puede estar vacío");
        }
        if (minInstances <= 0 || maxInstances < minInstances) {
            throw new IllegalArgumentException("Rango de instancias inválido");
        }
        if (targetLagPerInstance <= 0) {
            throw new IllegalArgumentException("targetLagPerInstance debe ser > 0");
        }
        if (cooldownTicks < 0) {
            throw new IllegalArgumentException("cooldownTicks no puede ser negativo");
        }

        this.simulator = simulator;
        this.topic = topic;
        this.minInstances = minInstances;
        this.maxInstances = maxInstances;
        this.targetLagPerInstance = targetLagPerInstance;
        this.cooldownTicks = cooldownTicks;

        this.currentInstances = minInstances;
        this.ticksSinceLastScale = cooldownTicks;
    }

    public int getCurrentInstances() {
        return currentInstances;
    }

    public Map<String, List<Integer>> evaluatePressure(Cluster clusterMock, long totalLag) {
        if (clusterMock == null) {
            throw new IllegalArgumentException("clusterMock no puede ser null");
        }
        if (totalLag < 0) {
            throw new IllegalArgumentException("totalLag no puede ser negativo");
        }

        List<PartitionInfo> partitions = clusterMock.partitionsForTopic(topic);
        int numPartitions = (partitions == null) ? 0 : partitions.size();
        if (numPartitions <= 0) {
            throw new IllegalArgumentException("El topic no tiene particiones en el Cluster: " + topic);
        }

        if (ticksSinceLastScale < cooldownTicks) {
            ticksSinceLastScale++;
            return simulator.assignPartitions(numPartitions, currentInstances);
        }

        int effectiveMax = Math.min(maxInstances, numPartitions);
        int currentEffective = Math.min(currentInstances, numPartitions);
        int desiredInstances;

        if (totalLag == 0) {
            desiredInstances = Math.min(minInstances, numPartitions);
        } else {
            long needed = (totalLag + targetLagPerInstance - 1) / targetLagPerInstance;
            desiredInstances = (int) Math.min(effectiveMax, Math.max(Math.min(minInstances, numPartitions), needed));
        }

        if (desiredInstances != currentEffective) {
            currentInstances = desiredInstances;
            ticksSinceLastScale = 0;
        } else {
            currentInstances = currentEffective;
            ticksSinceLastScale++;
        }

        return simulator.assignPartitions(numPartitions, currentInstances);
    }
}