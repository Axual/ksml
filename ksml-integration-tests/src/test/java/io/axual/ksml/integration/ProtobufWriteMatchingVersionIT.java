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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.DynamicMessage;
import io.apicurio.registry.serde.protobuf.ProtobufKafkaDeserializer;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.notation.protobuf.confluent.ConfluentProtobufNotationProvider;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.integration.testutil.KSMLRunnerTestUtil;
import io.axual.ksml.integration.testutil.SharedKsmlInfra;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * KSML writes to a topic that it does not own: it picks the newest registered version that has the shape of its
 * local schema and writes the id of that version, in Apicurio Registry and in Confluent Schema Registry. The owner's
 * readers and KSML itself read the records.
 */
class ProtobufWriteMatchingVersionIT {
    private static final String ENTRY = "protobuf_pinned";
    private static final int CONFLUENT_HTTP = 8081;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String V1 = """
            syntax = "proto3";
            package it.pinned;
            message Sensor { string id = 1; int64 value = 2; }
            """;
    // The owner's text of V1: other comments, options and layout, the same shape
    private static final String OWNER_V1 = """
            // Registered by the owner of the topic
            syntax = "proto3";
            package it.pinned;
            option java_package = "com.example.sensors";

            message Sensor {
              string id = 1;    // the sensor
              int64 value = 2;
            }
            """;
    private static final String OWNER_V2 = OWNER_V1.replace("int64 value = 2;", "int64 value = 2;\n  string unit = 3;");
    private static final String OTHER_TYPE = V1.replace("int64 value = 2;", "string value = 2;");
    private static final StructType SENSOR = new StructType((StructSchema) new ProtobufDescriptorSchemaMapper().toDataSchema(
            ProtoFileParser.parse(Map.of("sensor.proto", V1), "sensor.proto").findMessageTypeByName("Sensor")));

    private static GenericContainer<?> confluent;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @BeforeAll
    static void startRegistries() throws Exception {
        KSMLRunnerTestUtil.waitForSchemaRegistryReady(apicurioUrl(""), Duration.ofMinutes(1));
        confluent = new GenericContainer<>("confluentinc/cp-schema-registry:8.0.0")
                .withNetwork(SharedKsmlInfra.network())
                .withExposedPorts(CONFLUENT_HTTP)
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", "confluent-pinned")
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:" + CONFLUENT_HTTP)
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://broker:9093")
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC", "_schemas_protobuf_pinned")
                .waitingFor(Wait.forLogMessage(".*Server started, listening for requests.*\\n", 1).withStartupTimeout(Duration.ofMinutes(3)))
                .dependsOn(SharedKsmlInfra.kafka());
        confluent.start();
    }

    @AfterAll
    static void stopRegistries() {
        if (confluent != null) confluent.stop();
    }

    // --- Apicurio --------------------------------------------------------------------------------

    @Test
    void apicurioWritesTheIdOfTheMatchingVersionAlsoAfterTheOwnerAddsAField() throws Exception {
        final var topic = topic();
        final var v1 = apicurioRegister(topic + "-value", OWNER_V1);

        final var first = writeAfterStartup(apicurio(), topic);
        assertThat(idOf(first)).isEqualTo(v1.path("contentId").asLong());
        assertReadable(topic, first);

        apicurioRegister(topic + "-value", OWNER_V2);
        // A new notation, as after a restart of KSML
        final var afterRestart = writeAfterStartup(apicurio(), topic);
        assertThat(idOf(afterRestart)).isEqualTo(v1.path("contentId").asLong());
        assertReadable(topic, afterRestart);
    }

    @Test
    void apicurioStopsWhenNoVersionHasTheShapeOfTheLocalSchema() throws Exception {
        final var topic = topic();
        apicurioRegister(topic + "-value", OTHER_TYPE);

        final var notation = apicurio();
        assertThatThrownBy(() -> notation.checkWrite(SENSOR, false, topic))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation " + ENTRY + " can not write the value of a record to topic " + topic)
                .hasMessageContaining("artifact '" + topic + "-value'")
                .hasMessageContaining("in version 1, field 2 (value) of message it.pinned.Sensor");
    }

    // --- Confluent -------------------------------------------------------------------------------

    @Test
    void confluentWritesTheIdOfTheMatchingVersionAlsoAfterTheOwnerAddsAField() throws Exception {
        final var topic = topic();
        final var v1 = confluentRegister(topic + "-value", OWNER_V1);

        final var first = writeAfterStartup(confluent(), topic);
        assertThat(idOf(first)).isEqualTo(v1);
        assertReadableByConfluent(topic, first);

        confluentRegister(topic + "-value", OWNER_V2);
        final var afterRestart = writeAfterStartup(confluent(), topic);
        assertThat(idOf(afterRestart)).isEqualTo(v1);
        assertReadableByConfluent(topic, afterRestart);
    }

    @Test
    void confluentStopsWhenNoVersionHasTheShapeOfTheLocalSchema() throws Exception {
        final var topic = topic();
        confluentRegister(topic + "-value", OTHER_TYPE);

        final var notation = confluent();
        assertThatThrownBy(() -> notation.checkWrite(SENSOR, false, topic))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("subject '" + topic + "-value'")
                .hasMessageContaining("in version 1, field 2 (value) of message it.pinned.Sensor");
    }

    // --- helpers ---------------------------------------------------------------------------------

    private static String topic() {
        return "pinned_" + UUID.randomUUID();
    }

    private static Notation apicurio() {
        return new ApicurioProtobufNotationProvider().createNotation(new NotationContext(ENTRY, Map.of(), null, null, null,
                Map.of("apicurio.registry.url", apicurioUrl("/apis/registry/v3"))));
    }

    private static Notation confluent() {
        return new ConfluentProtobufNotationProvider().createNotation(new NotationContext(ENTRY, Map.of(), null, null, null,
                Map.of("schema.registry.url", confluentUrl(), "auto.register.schemas", "false")));
    }

    // Checks the write as KSML does at startup, then writes one record
    private static byte[] writeAfterStartup(Notation notation, String topic) {
        notation.checkWrite(SENSOR, false, topic);
        final var sensor = new DataStruct(SENSOR.schema());
        sensor.put("id", new DataString("s1"));
        sensor.put("value", new DataLong(7L));
        return notation.serde(SENSOR, false).serializer().serialize(topic, new RecordHeaders(), sensor);
    }

    // Both wire formats start with a magic byte 0 and the 4-byte id
    private static long idOf(byte[] bytes) {
        assertThat(bytes[0]).isZero();
        return ByteBuffer.wrap(bytes, 1, 4).getInt();
    }

    private static void assertReadable(String topic, byte[] bytes) {
        try (Deserializer<DynamicMessage> owner = new ProtobufKafkaDeserializer<>()) {
            owner.configure(Map.of(
                    "apicurio.registry.url", apicurioUrl("/apis/registry/v3"),
                    "apicurio.registry.use-id", "contentId",
                    "apicurio.registry.id-handler", "io.apicurio.registry.serde.Default4ByteIdHandler"), false);
            assertSensor(owner.deserialize(topic, new RecordHeaders(), bytes));
        }
        assertReadByKsml(apicurio(), topic, bytes);
    }

    private static void assertReadableByConfluent(String topic, byte[] bytes) {
        try (Deserializer<DynamicMessage> owner = new KafkaProtobufDeserializer<>()) {
            owner.configure(Map.of("schema.registry.url", confluentUrl()), false);
            assertSensor(owner.deserialize(topic, new RecordHeaders(), bytes));
        }
        assertReadByKsml(confluent(), topic, bytes);
    }

    private static void assertSensor(DynamicMessage message) {
        assertThat(message.getField(message.getDescriptorForType().findFieldByName("id"))).isEqualTo("s1");
        assertThat(message.getField(message.getDescriptorForType().findFieldByName("value"))).isEqualTo(7L);
    }

    // KSML reads the bytes with its own reader, which checks the schema id
    private static void assertReadByKsml(Notation notation, String topic, byte[] bytes) {
        final var read = notation.serde(SENSOR, false).deserializer().deserialize(topic, new RecordHeaders(), bytes);
        assertThat(read).isInstanceOfSatisfying(DataStruct.class, struct -> {
            assertThat(struct.get("id")).isEqualTo(new DataString("s1"));
            assertThat(struct.get("value")).isEqualTo(new DataLong(7L));
        });
    }

    private static JsonNode apicurioRegister(String artifactId, String schema) throws Exception {
        final var body = JSON.createObjectNode();
        body.put("artifactId", artifactId);
        body.put("artifactType", "PROTOBUF");
        body.putObject("firstVersion").putObject("content").put("content", schema).put("contentType", "application/x-protobuf");
        final var response = post(apicurioUrl("/apis/registry/v3/groups/default/artifacts?ifExists=CREATE_VERSION"), "application/json", JSON.writeValueAsString(body));
        return response.path("version");
    }

    private static long confluentRegister(String subject, String schema) throws Exception {
        final var body = JSON.createObjectNode();
        body.put("schemaType", "PROTOBUF");
        body.put("schema", schema);
        final var url = confluentUrl() + "/subjects/" + URLEncoder.encode(subject, StandardCharsets.UTF_8) + "/versions";
        return post(url, "application/vnd.schemaregistry.v1+json", JSON.writeValueAsString(body)).path("id").asLong();
    }

    private static JsonNode post(String url, String contentType, String body) throws Exception {
        final var request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", contentType)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        final var response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("POST %s: %s", url, response.body()).isBetween(200, 299);
        return JSON.readTree(response.body());
    }

    private static String apicurioUrl(String path) {
        return "http://localhost:" + SharedKsmlInfra.schemaRegistry().getMappedPort(8081) + path;
    }

    private static String confluentUrl() {
        return "http://localhost:" + confluent.getMappedPort(CONFLUENT_HTTP);
    }
}
