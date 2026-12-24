package io.confluent.examples.streams.practicalquestions;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.Future;

public class ProducerSendDemo {

    public static final String DEFAULT_TOPIC = "clicks-input";

    public static void main(String[] args) throws Exception {
        Properties props = defaultProperties("localhost:9092");
        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            RecordMetadata metadata = sendSync(producer, DEFAULT_TOPIC, "user-1", "click");
            System.out.printf(
                    "Enviado a topic=%s partition=%d offset=%d%n",
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset()
            );
        }
    }

    public static Properties defaultProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return props;
    }

    public static Future<RecordMetadata> sendAsync(
            Producer<String, String> producer,
            String topic,
            String key,
            String value
    ) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        return producer.send(record);
    }

    public static RecordMetadata sendSync(
            Producer<String, String> producer,
            String topic,
            String key,
            String value
    ) throws Exception {
        Future<RecordMetadata> future = sendAsync(producer, topic, key, value);
        return future.get();
    }
}