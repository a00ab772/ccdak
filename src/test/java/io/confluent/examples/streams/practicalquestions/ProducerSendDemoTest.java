package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.Future;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class ProducerSendDemoTest {

    @Test
    public void sendReturnsFutureOfRecordMetadata() throws Exception {
        String topic = ProducerSendDemo.DEFAULT_TOPIC;
        Node node = new Node(0, "localhost", 9092);
        PartitionInfo partitionInfo = new PartitionInfo(topic, 0, node, new Node[]{node}, new Node[]{node});
        Cluster cluster = new Cluster(
                "test-cluster",
                Collections.singletonList(node),
                Collections.singletonList(partitionInfo),
                Collections.emptySet(),
                Collections.emptySet()
        );

        StringSerializer serializer = new StringSerializer();
        MockProducer<String, String> producer = new MockProducer<>(cluster, true, serializer, serializer);

        Future<RecordMetadata> future = ProducerSendDemo.sendAsync(producer, topic, "user-1", "click");
        assertNotNull(future);

        RecordMetadata metadata = future.get();
        assertNotNull(metadata);
        assertEquals(topic, metadata.topic());
        assertEquals(0, metadata.partition());
        assertTrue(metadata.offset() >= 0L);

        List<org.apache.kafka.clients.producer.ProducerRecord<String, String>> history = producer.history();
        assertEquals(1, history.size());
        assertEquals("user-1", history.get(0).key());
        assertEquals("click", history.get(0).value());
    }
}