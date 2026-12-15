package io.axual.ksml.integration;

/*-
 * ========================LICENSE_START=================================
 * KSML Integration Tests
 * %%
 * Copyright (C) 2021 - 2026 Axual B.V.
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * =========================LICENSE_END==================================
 */

import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import io.apicurio.registry.serde.jsonschema.JsonSchemaKafkaDeserializer;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaDeserializer;
import io.axual.ksml.integration.testutil.ApicurioSchemaRegistryContainer;
import io.axual.ksml.integration.testutil.KSMLContainer;
import io.axual.ksml.integration.testutil.KSMLRunnerTestUtil;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * KSML reads a record with stale schema id headers and writes it to topics of other formats. Downstream readers that
 * look at the headers first, Apicurio with headers.enabled=true and Confluent with its defaults, must read the new
 * schema id, not the stale one.
 */
@Testcontainers
class SchemaIdHeadersIT {
    private static final String INPUT = "schema_id_headers_input";
    private static final String APICURIO_AVRO = "schema_id_headers_apicurio_avro";
    private static final String APICURIO_AVRO_HEADERS = "schema_id_headers_apicurio_avro_headers";
    private static final String APICURIO_JSONSCHEMA = "schema_id_headers_apicurio_jsonschema";
    private static final String APICURIO_PROTOBUF = "schema_id_headers_apicurio_protobuf";
    private static final String CONFLUENT_AVRO = "schema_id_headers_confluent_avro";

    static final Network network = Network.newNetwork();

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.0.0")
            .withNetwork(network)
            .withNetworkAliases("broker")
            .withExposedPorts(9092, 9093);

    @Container
    static final ApicurioSchemaRegistryContainer schemaRegistry = new ApicurioSchemaRegistryContainer()
            .withNetwork(network)
            .withLegacyIdMode();

    @Container
    static final KSMLContainer ksml = new KSMLContainer()
            .withKsmlFiles("/schema-id-headers", "processor.yaml", "Reading.avsc", "Reading.json", "Reading.proto")
            .withKafka(kafka)
            .withApicurioAndConfluentRegistry(schemaRegistry)
            .withTopics(INPUT, APICURIO_AVRO, APICURIO_AVRO_HEADERS, APICURIO_JSONSCHEMA, APICURIO_PROTOBUF, CONFLUENT_AVRO)
            .withSetupCallback(container -> registerJsonSchema())
            .dependsOn(kafka, schemaRegistry);

    @BeforeAll
    static void produceInputWithStaleHeaders() {
        final var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        final var headers = new RecordHeaders();
        headers.add("traceparent", "00-trace-span-01".getBytes(StandardCharsets.UTF_8));
        headers.add("apicurio.value.globalId", longBytes(987654321L));
        headers.add("apicurio.value.contentId", longBytes(987654321L));
        headers.add("apicurio.value.msgType", "stale.Message".getBytes(StandardCharsets.UTF_8));
        headers.add("apicurio.protobuf.type", "stale.Message".getBytes(StandardCharsets.UTF_8));
        headers.add("__value_schema_id", confluentGuidHeader());
        try (var producer = new KafkaProducer<String, String>(props)) {
            producer.send(new ProducerRecord<>(INPUT, null, "sensor1", "{\"name\": \"sensor1\", \"value\": \"42\"}", headers));
            producer.flush();
        }
    }

    @Test
    void apicurioAvroReaderWithHeadersReadsTheNewSchema() {
        final var rec = readOne(APICURIO_AVRO);
        assertThat(headerNames(rec)).containsExactly("traceparent");
        assertThat(String.valueOf(apicurioReader(new AvroKafkaDeserializer<>(), rec))).contains("\"value\": \"42\"");
    }

    @Test
    void apicurioAvroWithHeadersWritesExactlyOneIdHeader() {
        final var rec = readOne(APICURIO_AVRO_HEADERS);
        final var apicurioHeaders = headerNames(rec).stream().filter(name -> name.startsWith("apicurio.")).toList();
        assertThat(apicurioHeaders).isNotEmpty().doesNotHaveDuplicates();
        assertThat(headerNames(rec)).contains("traceparent");
        assertThat(String.valueOf(apicurioReader(new AvroKafkaDeserializer<>(), rec))).contains("\"value\": \"42\"");
    }

    @Test
    void apicurioJsonSchemaReaderWithHeadersReadsTheNewSchema() {
        final var rec = readOne(APICURIO_JSONSCHEMA);
        assertThat(headerNames(rec)).containsExactly("traceparent");
        assertThat(String.valueOf(apicurioReader(new JsonSchemaKafkaDeserializer<>(), rec))).contains("42");
    }

    @Test
    void apicurioProtobufReaderWithHeadersReadsTheNewSchema() {
        final var rec = readOne(APICURIO_PROTOBUF);
        assertThat(headerNames(rec)).containsExactly("traceparent");
        assertThat(String.valueOf(apicurioReader(new ProtobufKafkaDeserializer<>(), rec))).contains("value: \"42\"");
    }

    @Test
    void confluentAvroReaderWithDefaultsReadsTheNewSchema() {
        final var rec = readOne(CONFLUENT_AVRO);
        assertThat(headerNames(rec)).containsExactly("traceparent");
        try (var deserializer = new KafkaAvroDeserializer()) {
            deserializer.configure(Map.of("schema.registry.url", registryUrl("/apis/ccompat/v7")), false);
            assertThat(String.valueOf(deserializer.deserialize(rec.topic(), rec.headers(), rec.value()))).contains("\"value\": \"42\"");
        }
    }

    // The Apicurio JSON Schema serializer does not register a schema by itself
    private static void registerJsonSchema() throws Exception {
        final var registryUrl = registryUrl("");
        final var schema = Files.readString(Path.of(SchemaIdHeadersIT.class.getResource("/schema-id-headers/Reading.json").toURI()));
        KSMLRunnerTestUtil.waitForSchemaRegistryReady(registryUrl, Duration.ofMinutes(1));
        KSMLRunnerTestUtil.registerJsonSchema(registryUrl, APICURIO_JSONSCHEMA + "-value", schema);
    }

    private static Object apicurioReader(Deserializer<?> deserializer, ConsumerRecord<String, byte[]> rec) {
        try (deserializer) {
            deserializer.configure(Map.of(
                    "apicurio.registry.url", registryUrl("/apis/registry/v3"),
                    "apicurio.registry.headers.enabled", "true",
                    "apicurio.registry.use-id", "contentId",
                    "apicurio.registry.id-handler", "io.apicurio.registry.serde.Default4ByteIdHandler"), false);
            return deserializer.deserialize(rec.topic(), rec.headers(), rec.value());
        }
    }

    private static ConsumerRecord<String, byte[]> readOne(String topic) {
        final var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "schema-id-headers-" + topic);
        try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(topic));
            final var received = new ArrayList<ConsumerRecord<String, byte[]>>();
            await().atMost(Duration.ofSeconds(60)).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(received::add);
                return !received.isEmpty();
            });
            assertThat(received).hasSize(1);
            return received.getFirst();
        }
    }

    private static List<String> headerNames(ConsumerRecord<String, byte[]> rec) {
        return Arrays.stream(rec.headers().toArray()).map(Header::key).toList();
    }

    private static String registryUrl(String path) {
        return "http://localhost:" + schemaRegistry.getMappedPort(8081) + path;
    }

    private static byte[] longBytes(long value) {
        return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
    }

    // The Confluent header format: a magic byte 1, then the GUID of a schema that the registry does not have
    private static byte[] confluentGuidHeader() {
        final var guid = UUID.randomUUID();
        return ByteBuffer.allocate(17).put((byte) 1).putLong(guid.getMostSignificantBits()).putLong(guid.getLeastSignificantBits()).array();
    }
}
