package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

public class VipCustomerPartitioner implements Partitioner {

    public static final String VIP_CUSTOMER = "ABC";
    public static final int VIP_PARTITION = 0;

    @Override
    public int partition(
            String topic,
            Object key,
            byte[] keyBytes,
            Object value,
            byte[] valueBytes,
            Cluster cluster
    ) {
        int numPartitions = cluster.partitionCountForTopic(topic);
        if (numPartitions <= 0) {
            throw new IllegalArgumentException("Topic has no partitions: " + topic);
        }

        if (VIP_CUSTOMER.equals(key)) {
            return VIP_PARTITION;
        }

        if (numPartitions == 1) {
            return VIP_PARTITION;
        }

        byte[] effectiveKeyBytes = keyBytes;
        if (effectiveKeyBytes == null && key != null) {
            effectiveKeyBytes = key.toString().getBytes(StandardCharsets.UTF_8);
        }

        int nonVipPartitions = numPartitions - 1;
        if (effectiveKeyBytes == null) {
            return 1 + (Math.abs(Objects.hashCode(value)) % nonVipPartitions);
        }

        int hash = Utils.toPositive(Utils.murmur2(effectiveKeyBytes));
        return 1 + (hash % nonVipPartitions);
    }

    @Override
    public void close() {
        // No resources to release
    }

    @Override
    public void configure(Map<String, ?> configs) {
        // No custom configs required
    }
}