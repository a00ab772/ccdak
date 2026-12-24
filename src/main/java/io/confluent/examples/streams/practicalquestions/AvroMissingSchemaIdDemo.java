package io.confluent.examples.streams.practicalquestions;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.common.errors.SerializationException;

import java.nio.charset.StandardCharsets;
import java.util.Map;

public class AvroMissingSchemaIdDemo {

    public static final String DEFAULT_TOPIC = "reviews-avro";

    public static Map<String, Object> defaultDeserializerConfig(String schemaRegistryUrl) {
        return Map.of(
                KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl,
                KafkaAvroDeserializerConfig.AUTO_REGISTER_SCHEMAS, false
        );
    }

    public static Object deserializePayload(
            KafkaAvroDeserializer deserializer,
            String topic,
            byte[] payload
    ) throws SerializationException {
        return deserializer.deserialize(topic, payload);
    }

    public static void main(String[] args) {
        KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer();
        deserializer.configure(defaultDeserializerConfig("http://localhost:8081"), false);

        byte[] rawJsonWithoutHeader = "{\"review\":\"great\"}".getBytes(StandardCharsets.UTF_8);
        try {
            deserializePayload(deserializer, DEFAULT_TOPIC, rawJsonWithoutHeader);
        } catch (SerializationException ex) {
            System.out.println("Fallo esperado sin Schema ID: " + ex.getMessage());
        } finally {
            deserializer.close();
        }
    }
}