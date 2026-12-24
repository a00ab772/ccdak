package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

public class NonExistentPartitionConsumerExample {

    public static KafkaConsumer<String, String> createConsumer(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return new KafkaConsumer<>(props);
    }

    /**
     * Asigna manualmente particiones (incluyendo una que puede no existir) y ejecuta
     * un ciclo de poll. Si el clúster devuelve error de partición/metadatos, propaga
     * la excepción (KafkaException) y detiene el procesamiento.
     */
    public static int consumeOnce(
            Consumer<String, String> consumer,
            List<TopicPartition> partitions,
            Duration pollTimeout
    ) throws KafkaException {
        consumer.assign(partitions);

        int processed = 0;
        ConsumerRecords<String, String> records = consumer.poll(pollTimeout);
        for (ConsumerRecord<String, String> record : records) {
            processed++;
        }
        return processed;
    }

    public static void main(String[] args) {
        String bootstrap = args.length > 0 ? args[0] : "localhost:9094";
        List<TopicPartition> partitions = Arrays.asList(
                new TopicPartition("prueba", 0),
                new TopicPartition("prueba", 999) // partición inexistente
        );

        try (KafkaConsumer<String, String> consumer = createConsumer(bootstrap, "grupo-lag-demo")) {
            int count = consumeOnce(consumer, partitions, Duration.ofSeconds(5));
            System.out.println("Registros procesados: " + count);
        }
    }
}