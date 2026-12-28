package io.confluent.examples.streams.practicalquestions;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;

public class ReservedCustomerPartitioner implements Partitioner {

    private static final String RESERVED_CUSTOMER = "ABC";
    private static final int RESERVED_PARTITION = 0;

    @Override
    public int partition(
            String topic,
            Object key,
            byte[] keyBytes,
            Object value,
            byte[] valueBytes,
            Cluster cluster) {

        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();
        if (numPartitions == 0) {
            throw new IllegalStateException("Topic has no partitions: " + topic);
        }

        // Si solo hay 1 partición, no queda otra que usar la 0
        if (numPartitions == 1) {
            return 0;
        }

        if (RESERVED_CUSTOMER.equals(key)) {
            return RESERVED_PARTITION;
        }

        int otherPartitionsCount = numPartitions - 1;
        byte[] effectiveKeyBytes = keyBytes;
        if (effectiveKeyBytes == null && key != null) {
            effectiveKeyBytes = key.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }

        if (effectiveKeyBytes == null) {
            // Sin clave: distribuir en el rango no reservado (1..numPartitions-1)
            return 1 + Math.floorMod(topic.hashCode(), otherPartitionsCount);
        }

        int bucket = Utils.toPositive(Utils.murmur2(effectiveKeyBytes)) % otherPartitionsCount;
        return 1 + bucket;
    }

    @Override
    public void close() {
        // Nada que liberar
    }

    @Override
    public void configure(Map<String, ?> configs) {
        // Sin configuración adicional por ahora
    }
}