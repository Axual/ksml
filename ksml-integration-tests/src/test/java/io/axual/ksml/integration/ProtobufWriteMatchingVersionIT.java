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
import io.axual.ksml.data.exception.RecordSchemaException;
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
import io.axual.ksml.integration.testutil.KSMLRunnerTestUtil.KSMLRunnerWrapper;
import io.axual.ksml.integration.testutil.SharedKsmlInfra;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.context.strategy.ContextNameStrategy;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.axual.ksml.integration.testutil.KafkaTestUtil.createTopics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * KSML writes to a topic that it does not own: it picks the newest registered version that has the shape of its
 * local schema and writes the id of that version, in Apicurio Registry and in Confluent Schema Registry. The owner's
 * readers and KSML itself read the records. KSML also checks the producer's schema of each record it reads. The last
 * tests run the KSML runner with a producer and a pipeline.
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
    private static final String V2 = V1.replace("int64 value = 2;", "int64 value = 2; string unit = 3;");
    private static final String COMMON = """
            syntax = "proto3";
            package it.pinned;
            message Unit { string name = 1; }
            """;
    private static final String OWNER_COMMON = "// The owner's shared types\n" + COMMON.replace("{ string name = 1; }", "{\n  string name = 1; // for example \"C\"\n}");
    private static final String READING = """
            syntax = "proto3";
            package it.pinned;
            import "common.proto";
            message Reading { string id = 1; Unit unit = 2; }
            """;
    private static final String SENSOR_WITH_UNIT = """
            syntax = "proto3";
            package it.pinned;
            import "common.proto";
            message Sensor { string id = 1; int64 value = 2; Unit unit = 3; }
            """;
    private static final StructType READING_TYPE = new StructType((StructSchema) new ProtobufDescriptorSchemaMapper().toDataSchema(
            ProtoFileParser.parse(Map.of("reading.proto", READING, "common.proto", COMMON), "reading.proto").findMessageTypeByName("Reading")));
    private static final StructType SENSOR = sensorType(V1);
    private static final StructType SENSOR_V2 = sensorType(V2);
    private static final StructType SENSOR_OTHER_TYPE = sensorType(OTHER_TYPE);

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

    @TempDir
    Path workDirectory;

    private KSMLRunnerWrapper runner;

    @AfterEach
    void stopRunner() {
        if (runner != null) runner.stop();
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

    @Test
    void apicurioSkipsANewerVersionWhoseImportIsDisabled() throws Exception {
        final var topic = topic();
        final var v1 = apicurioRegister(topic + "-value", OWNER_V1);
        apicurioRegister(topic + "-common", COMMON);
        apicurioRegister(topic + "-value", SENSOR_WITH_UNIT, "common.proto", topic + "-common");
        disableApicurioVersion(topic + "-common", "1");

        final var written = writeAfterStartup(apicurio(), topic);
        assertThat(idOf(written)).isEqualTo(v1.path("contentId").asLong());
        assertReadable(topic, written);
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

    // --- Confluent schema contexts ---------------------------------------------------------------

    /**
     * Puts every subject in the context {@code .pinned}, as a Confluent context name strategy does.
     */
    public static class PinnedContext implements ContextNameStrategy {
        @Override
        public String contextName(String topic) {
            return "pinned";
        }
    }

    @Test
    void confluentWritesTheMatchingVersionOfASubjectInTheContextOfTheContextNameStrategy() throws Exception {
        final var topic = topic();
        final var v1 = confluentRegister(":.pinned:" + topic + "-value", OWNER_V1);
        confluentRegister(":.pinned:" + topic + "-value", OWNER_V2);

        final var config = Map.<String, String>of(AbstractKafkaSchemaSerDeConfig.CONTEXT_NAME_STRATEGY, PinnedContext.class.getName());
        final var bytes = writeAfterStartup(confluent(config), topic);
        assertThat(idOf(bytes)).isEqualTo(v1);
        assertReadableByConfluent(topic, bytes, config);
    }

    @Test
    void confluentWritesTheMatchingVersionWhenTheRegistryUrlNamesAContext() throws Exception {
        final var topic = topic();
        final var context = "/contexts/.url";
        final var v1 = confluentRegister(context, topic + "-value", OWNER_V1);
        confluentRegister(context, topic + "-value", OWNER_V2);

        final var config = Map.<String, String>of("schema.registry.url", confluentUrl() + context);
        final var bytes = writeAfterStartup(confluent(config), topic);
        assertThat(idOf(bytes)).isEqualTo(v1);
        assertReadableByConfluent(topic, bytes, config);
    }

    // --- Confluent schemas with imports ----------------------------------------------------------

    @Test
    void confluentWritesTheMatchingVersionOfASchemaWithAnImportThatTheOwnerRegisteredWithOtherText() throws Exception {
        final var topic = topic();
        final var commonSubject = "common-" + topic;
        confluentRegister(commonSubject, OWNER_COMMON);
        final var v1 = confluentRegister("", topic + "-value", READING, "common.proto", commonSubject);

        final var bytes = writeReading(confluent(Map.of()), topic);
        assertThat(idOf(bytes)).isEqualTo(v1);
        try (Deserializer<DynamicMessage> owner = new KafkaProtobufDeserializer<>()) {
            owner.configure(Map.of("schema.registry.url", confluentUrl()), false);
            final var message = owner.deserialize(topic, new RecordHeaders(), bytes);
            assertThat(message.getField(message.getDescriptorForType().findFieldByName("id"))).isEqualTo("r1");
        }
    }

    @Test
    void confluentWritesTheMatchingVersionOfASchemaWithAnImportRegisteredUnderTheImportPath() throws Exception {
        final var topic = topic();
        confluentRegister("common.proto", COMMON);
        final var v1 = confluentRegister("", topic + "-value", READING, "common.proto", "common.proto");

        final var bytes = writeReading(confluent(Map.of()), topic);
        assertThat(idOf(bytes)).isEqualTo(v1);
    }

    // --- The writer schema check ---------------------------------------------------------------

    @Test
    void apicurioReadsARecordOfANewerVersionAndKeepsItsNewField() throws Exception {
        final var topic = topic();
        apicurioRegister(topic + "-value", V1);
        apicurioRegister(topic + "-value", V2);

        assertReadsNewerVersion(apicurio(), apicurio(), topic);
    }

    @Test
    void apicurioChecksARecordWithAChangedFieldType() throws Exception {
        final var topic = topic();
        apicurioRegister(topic + "-value", OTHER_TYPE);

        assertChecksChangedType(apicurio(), apicurio(Map.of("writerSchemaCheck", "warn")), topic);
    }

    @Test
    void confluentReadsARecordOfANewerVersionAndKeepsItsNewField() throws Exception {
        final var topic = topic();
        confluentRegister(topic + "-value", V1);
        confluentRegister(topic + "-value", V2);

        assertReadsNewerVersion(confluent(), confluent(), topic);
    }

    @Test
    void confluentChecksARecordWithAChangedFieldType() throws Exception {
        final var topic = topic();
        confluentRegister(topic + "-value", OTHER_TYPE);

        assertChecksChangedType(confluent(), confluent(Map.of(), Map.of("writerSchemaCheck", "warn")), topic);
    }

    // A producer writes version 2; KSML reads it with version 1 and writes the new field back
    private static void assertReadsNewerVersion(Notation producer, Notation ksml, String topic) {
        final var sensor = new DataStruct(SENSOR_V2.schema());
        sensor.put("id", new DataString("s1"));
        sensor.put("value", new DataLong(7L));
        sensor.put("unit", new DataString("C"));
        final var bytes = write(producer, SENSOR_V2, topic, sensor);

        final var read = (DataStruct) ksml.serde(SENSOR, false).deserializer().deserialize(topic, new RecordHeaders(), bytes);
        assertThat(read.get("value")).isEqualTo(new DataLong(7L));
        assertThat(read.get("unit")).isNull();
        read.put("value", new DataLong(8L));

        final var written = ksml.serde(SENSOR, false).serializer().serialize(topic, new RecordHeaders(), read);
        final var again = (DataStruct) producer.serde(SENSOR_V2, false).deserializer().deserialize(topic, new RecordHeaders(), written);
        assertThat(again.get("value")).isEqualTo(new DataLong(8L));
        assertThat(again.get("unit")).isEqualTo(new DataString("C"));
    }

    // A producer changed the type of field 2; the default check fails the record, warn reads it
    private static void assertChecksChangedType(Notation producer, Notation warn, String topic) {
        final var sensor = new DataStruct(SENSOR_OTHER_TYPE.schema());
        sensor.put("id", new DataString("s1"));
        sensor.put("value", new DataString("seven"));
        final var bytes = write(producer, SENSOR_OTHER_TYPE, topic, sensor);
        final var deserializer = producer.serde(SENSOR, false).deserializer();
        final var headers = new RecordHeaders();

        assertThatThrownBy(() -> deserializer.deserialize(topic, headers, bytes))
                .hasCauseInstanceOf(RecordSchemaException.class)
                .cause()
                .hasMessageContaining("Notation " + ENTRY + " can not read the value of a record on topic " + topic)
                .hasMessageContaining("of the producer can not be read exactly with the local schema");

        final var read = (DataStruct) warn.serde(SENSOR, false).deserializer().deserialize(topic, new RecordHeaders(), bytes);
        assertThat(read.get("id")).isEqualTo(new DataString("s1"));
    }

    private static byte[] write(Notation notation, StructType type, String topic, DataStruct value) {
        notation.checkWrite(type, false, topic);
        return notation.serde(type, false).serializer().serialize(topic, new RecordHeaders(), value);
    }

    // --- The KSML runner -------------------------------------------------------------------------

    @Test
    void runnerWritesTheIdOfTheMatchingVersionFromAProducerAndAPipeline() throws Exception {
        final var produced = topic();
        final var output = topic();
        final var producedV1 = apicurioRegister(produced + "-value", OWNER_V1).path("contentId").asLong();
        apicurioRegister(produced + "-value", OWNER_V2);
        final var outputV1 = apicurioRegister(output + "-value", OWNER_V1).path("contentId").asLong();
        apicurioRegister(output + "-value", OWNER_V2);

        runner = startRunner(produced, output);

        final var fromPipeline = firstValue(output);
        assertThat(idOf(fromPipeline)).isEqualTo(outputV1);
        assertReadable(output, fromPipeline);
        assertThat(idOf(firstValue(produced))).isEqualTo(producedV1);
    }

    @Test
    void runnerStopsWhenTheOnlyMatchingVersionOfAnOutputTopicIsDisabled() throws Exception {
        final var produced = topic();
        final var output = topic();
        apicurioRegister(produced + "-value", OWNER_V1);
        apicurioRegister(output + "-value", OWNER_V1);
        apicurioRegister(output + "-value", OWNER_V2);
        disableApicurioVersion(output + "-value", "1");

        runner = startRunner(produced, output);

        assertThat(runner.waitForExit(Duration.ofSeconds(90))).as("KSML stops at startup").isPresent();
        assertThat(Files.readString(workDirectory.resolve("ksml.log")))
                .contains("can not write the value of a record to topic " + output)
                .contains("artifact '" + output + "-value'");
    }

    private KSMLRunnerWrapper startRunner(String produced, String output) throws Exception {
        final var bootstrapServers = SharedKsmlInfra.kafka().getBootstrapServers();
        createTopics(bootstrapServers, List.of(produced, output));
        final var configPath = KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, "/protobuf-write-matching-version",
                new String[]{"producer.yaml", "processor.yaml", "Sensor.proto"}, bootstrapServers, null,
                new KSMLRunnerTestUtil.SchemaRegistryConfig("http://schema-registry:8081", apicurioUrl("")));
        for (final var definition : List.of("producer.yaml", "processor.yaml")) {
            final var path = workDirectory.resolve(definition);
            Files.writeString(path, Files.readString(path)
                    .replace("pinned_runner_produced", produced)
                    .replace("pinned_runner_output", output));
        }
        final var result = new KSMLRunnerWrapper(configPath, Map.of(), workDirectory.resolve("ksml.log"));
        result.start();
        return result;
    }

    private static byte[] firstValue(String topic) {
        final Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedKsmlInfra.kafka().getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var consumer = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(topic));
            final var records = await().atMost(Duration.ofSeconds(90))
                    .until(() -> consumer.poll(Duration.ofSeconds(1)), polled -> !polled.isEmpty());
            return records.iterator().next().value();
        }
    }

    // --- helpers ---------------------------------------------------------------------------------

    private static String topic() {
        return "pinned_" + UUID.randomUUID();
    }

    private static StructType sensorType(String proto) {
        return new StructType((StructSchema) new ProtobufDescriptorSchemaMapper().toDataSchema(
                ProtoFileParser.parse(Map.of("sensor.proto", proto), "sensor.proto").findMessageTypeByName("Sensor")));
    }

    private static Notation apicurio() {
        return apicurio(Map.of());
    }

    private static Notation apicurio(Map<String, String> settings) {
        return new ApicurioProtobufNotationProvider().createNotation(new NotationContext(ENTRY, settings, null, null, null,
                Map.of("apicurio.registry.url", apicurioUrl("/apis/registry/v3"))));
    }

    private static Notation confluent() {
        return confluent(Map.of());
    }

    private static Notation confluent(Map<String, String> extra) {
        return confluent(extra, Map.of());
    }

    private static Notation confluent(Map<String, String> extra, Map<String, String> settings) {
        final var configs = new HashMap<>(Map.of("schema.registry.url", confluentUrl(), "auto.register.schemas", "false"));
        configs.putAll(extra);
        return new ConfluentProtobufNotationProvider().createNotation(new NotationContext(ENTRY, settings, null, null, null, configs));
    }

    private static byte[] writeReading(Notation notation, String topic) {
        notation.checkWrite(READING_TYPE, false, topic);
        final var unit = new DataStruct((StructSchema) READING_TYPE.schema().field("unit").schema());
        unit.put("name", new DataString("C"));
        final var reading = new DataStruct(READING_TYPE.schema());
        reading.put("id", new DataString("r1"));
        reading.put("unit", unit);
        return notation.serde(READING_TYPE, false).serializer().serialize(topic, new RecordHeaders(), reading);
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
        assertReadableByConfluent(topic, bytes, Map.of());
    }

    private static void assertReadableByConfluent(String topic, byte[] bytes, Map<String, String> extra) {
        try (Deserializer<DynamicMessage> owner = new KafkaProtobufDeserializer<>()) {
            final var configs = new HashMap<String, Object>(Map.of("schema.registry.url", confluentUrl()));
            configs.putAll(extra);
            owner.configure(configs, false);
            assertSensor(owner.deserialize(topic, new RecordHeaders(), bytes));
        }
        assertReadByKsml(confluent(extra), topic, bytes);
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
        return apicurioRegister(artifactId, schema, null, null);
    }

    // Registers a schema, with one reference to version 1 of an artifact when importName is set
    private static JsonNode apicurioRegister(String artifactId, String schema, String importName, String importArtifactId) throws Exception {
        final var body = JSON.createObjectNode();
        body.put("artifactId", artifactId);
        body.put("artifactType", "PROTOBUF");
        final var content = body.putObject("firstVersion").putObject("content").put("content", schema).put("contentType", "application/x-protobuf");
        if (importName != null) {
            content.putArray("references").addObject()
                    .put("groupId", "default").put("artifactId", importArtifactId).put("version", "1").put("name", importName);
        }
        final var response = post(apicurioUrl("/apis/registry/v3/groups/default/artifacts?ifExists=CREATE_VERSION"), "application/json", JSON.writeValueAsString(body));
        return response.path("version");
    }

    private static void disableApicurioVersion(String artifactId, String version) throws Exception {
        final var url = apicurioUrl("/apis/registry/v3/groups/default/artifacts/" + artifactId + "/versions/" + version + "/state");
        final var request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"state\":\"DISABLED\"}"))
                .build();
        final var response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("PUT %s: %s", url, response.body()).isBetween(200, 299);
    }

    private static long confluentRegister(String subject, String schema) throws Exception {
        return confluentRegister("", subject, schema, null, null);
    }

    private static long confluentRegister(String context, String subject, String schema) throws Exception {
        return confluentRegister(context, subject, schema, null, null);
    }

    // Registers a schema, with one reference when importName is set
    private static long confluentRegister(String context, String subject, String schema, String importName, String importSubject) throws Exception {
        final var body = JSON.createObjectNode();
        body.put("schemaType", "PROTOBUF");
        body.put("schema", schema);
        if (importName != null) {
            body.putArray("references").addObject().put("name", importName).put("subject", importSubject).put("version", 1);
        }
        final var url = confluentUrl() + context + "/subjects/" + URLEncoder.encode(subject, StandardCharsets.UTF_8) + "/versions";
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
