package io.confluent.examples.streams.practicalquestions;

import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AvroMissingSchemaIdDemoTest {

    private KafkaAvroDeserializer deserializer;

    @Before
    public void setUp() {
        deserializer = new KafkaAvroDeserializer();
        // URL ficticia: al faltar el magic byte (0x0), falla antes de consultar Schema Registry
        deserializer.configure(
                AvroMissingSchemaIdDemo.defaultDeserializerConfig("http://mock-registry:8081"),
                false
        );
    }

    @After
    public void tearDown() {
        if (deserializer != null) {
            deserializer.close();
        }
    }

    @Test
    public void throwsSerializationExceptionWhenPayloadHasNoSchemaIdHeader() {
        byte[] plainPayload = "not-avro-wire-format".getBytes(StandardCharsets.UTF_8);

        SerializationException ex = assertThrows(
                SerializationException.class,
                () -> AvroMissingSchemaIdDemo.deserializePayload(
                        deserializer,
                        AvroMissingSchemaIdDemo.DEFAULT_TOPIC,
                        plainPayload
                )
        );
        assertNotNull(ex.getMessage());
    }

    @Test
    public void deserializesValidAvroPayloadWithSchemaIdHeader() {
        SchemaRegistryClient schemaRegistry = new MockSchemaRegistryClient();
        String schemaString = "{\"type\":\"record\",\"name\":\"Review\",\"fields\":[{\"name\":\"review\",\"type\":\"string\"}]}";
        Schema schema = new Schema.Parser().parse(schemaString);

        GenericRecord record = new GenericData.Record(schema);
        record.put("review", "great");

        byte[] wirePayload;
        try (KafkaAvroSerializer serializer = new KafkaAvroSerializer(schemaRegistry)) {
            serializer.configure(
                    Map.of(
                            KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://mock-registry:8081",
                            KafkaAvroSerializerConfig.AUTO_REGISTER_SCHEMAS, true
                    ),
                    false
            );
            wirePayload = serializer.serialize(AvroMissingSchemaIdDemo.DEFAULT_TOPIC, record);
        }

        assertTrue(wirePayload.length > 5);
        assertEquals((byte) 0x0, wirePayload[0]);

        KafkaAvroDeserializer positiveDeserializer = new KafkaAvroDeserializer(schemaRegistry);
        try {
            positiveDeserializer.configure(
                    AvroMissingSchemaIdDemo.defaultDeserializerConfig("http://mock-registry:8081"),
                    false
            );

            Object result = AvroMissingSchemaIdDemo.deserializePayload(
                    positiveDeserializer,
                    AvroMissingSchemaIdDemo.DEFAULT_TOPIC,
                    wirePayload
            );

            assertTrue(result instanceof GenericRecord);
            assertEquals("great", ((GenericRecord) result).get("review").toString());
        } finally {
            positiveDeserializer.close();
        }
    }

    @Test
    public void throwsSerializationExceptionWhenMagicByteIsWrong() {
        byte[] body = "payload".getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(1 + 4 + body.length);
        buffer.put((byte) 0x7F); // No es el magic byte 0x0 de Confluent
        buffer.putInt(1);
        buffer.put(body);

        assertThrows(
                SerializationException.class,
                () -> AvroMissingSchemaIdDemo.deserializePayload(
                        deserializer,
                        AvroMissingSchemaIdDemo.DEFAULT_TOPIC,
                        buffer.array()
                )
        );
    }
}