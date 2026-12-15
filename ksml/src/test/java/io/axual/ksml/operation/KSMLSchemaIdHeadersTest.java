package io.axual.ksml.operation;

/*-
 * ========================LICENSE_START=================================
 * KSML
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

import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.avro.confluent.ConfluentAvroNotationProvider;
import io.axual.ksml.data.notation.confluent.MockConfluentSchemaRegistryClient;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.testutil.KSMLDriver;
import io.axual.ksml.testutil.KSMLTest;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.KSMLTopic;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * KSML removes the schema id headers of the input record before it writes to an output topic, and keeps the
 * other headers.
 */
@ExtendWith(KSMLTestExtension.class)
class KSMLSchemaIdHeadersTest {
    private static final String RENAMED_JSON = "renamed_json";
    private static final String HEADER_AVRO = "header_avro";
    private static final String PREFIX_AVRO = "prefix_avro";
    private static final String RENAMED_HEADER = "my.value.id";
    private static final byte[] STALE = "stale".getBytes(StandardCharsets.UTF_8);
    private static final List<String> SCHEMA_ID_HEADERS = List.of(
            "apicurio.value.globalId", "apicurio.value.contentId", "apicurio.value.contentHash",
            "apicurio.value.msgType", "apicurio.protobuf.type", "__value_schema_id",
            "apicurio.key.globalId", "apicurio.key.contentId", "apicurio.protobuf.type.key", "__key_schema_id",
            RENAMED_HEADER);

    @KSMLTopic(topic = "events")
    TestInputTopic<String, String> events;

    @KSMLTopic(topic = "plainOutput")
    TestOutputTopic<String, String> plainOutput;

    @KSMLTopic(topic = "extractedOutput")
    TestOutputTopic<String, String> extractedOutput;

    @KSMLTopic(topic = "renamedOutput")
    TestOutputTopic<String, String> renamedOutput;

    @KSMLDriver
    TopologyTestDriver driver;

    @BeforeAll
    static void registerNotations() {
        final var dataMapper = new DataObjectFlattener();
        final var typeMapper = new DataTypeFlattener();
        final var library = ExecutionContext.INSTANCE.notationLibrary();
        library.register(RENAMED_JSON, new JsonNotation(new NotationContext(dataMapper, typeMapper,
                Map.of("apicurio.registry.headers.value.globalId.name", RENAMED_HEADER))));

        final var registryClient = new MockConfluentSchemaRegistryClient();
        final var configs = registryClient.configs();
        configs.put("value.schema.id.serializer", "io.confluent.kafka.serializers.schema.id.HeaderSchemaIdSerializer");
        library.register(HEADER_AVRO, new ConfluentAvroNotationProvider(registryClient)
                .createNotation(new NotationContext(dataMapper, typeMapper, configs)));

        // Default Confluent settings: the id goes in the value, but the reader looks at __value_schema_id first
        final var prefixRegistryClient = new MockConfluentSchemaRegistryClient();
        library.register(PREFIX_AVRO, new ConfluentAvroNotationProvider(prefixRegistryClient)
                .createNotation(new NotationContext(dataMapper, typeMapper, prefixRegistryClient.configs())));
    }

    @AfterAll
    static void unregisterNotations() {
        ExecutionContext.INSTANCE.notationLibrary().unregister(RENAMED_JSON);
        ExecutionContext.INSTANCE.notationLibrary().unregister(HEADER_AVRO);
        ExecutionContext.INSTANCE.notationLibrary().unregister(PREFIX_AVRO);
    }

    @KSMLTest(topology = "pipelines/test-schema-id-headers.yaml", schemaDirectory = "schemas")
    void removesSchemaIdHeadersAndKeepsOtherHeaders() {
        events.pipeInput(new TestRecord<>("sensor1", "42", inputHeaders()));

        final var plain = plainOutput.readRecord();
        assertThat(plain.value()).isEqualTo("42");
        assertThat(names(plain.headers())).containsExactly("traceparent", "user-header");

        // The topic name extractor writes with the same rule
        assertThat(names(extractedOutput.readRecord().headers())).containsExactly("traceparent", "user-header");

        // A name that a notation setting gives to a schema id header is removed too
        assertThat(names(renamedOutput.readRecord().headers())).containsExactly("traceparent", "user-header");
    }

    @KSMLTest(topology = "pipelines/test-schema-id-headers.yaml", schemaDirectory = "schemas")
    void serializerWritesTheOnlySchemaIdHeader() {
        events.pipeInput(new TestRecord<>("sensor1", "42", inputHeaders()));

        final var avroOutput = driver.createOutputTopic("avroOutput", new StringDeserializer(), new ByteArrayDeserializer());
        final var headers = avroOutput.readRecord().headers();
        final var ids = Arrays.stream(headers.toArray()).filter(h -> h.key().equals("__value_schema_id")).toList();
        assertThat(ids).hasSize(1);
        assertThat(ids.getFirst().value()).isNotEqualTo(STALE);
        assertThat(names(headers)).containsExactly("traceparent", "user-header", "__value_schema_id");
    }

    @KSMLTest(topology = "pipelines/test-schema-id-headers.yaml", schemaDirectory = "schemas")
    void bytesValueKeepsItsSchemaIdHeaders() {
        final var rawEvents = driver.createInputTopic("rawEvents", new StringSerializer(), new ByteArraySerializer());
        rawEvents.pipeInput(new TestRecord<>("sensor1", new byte[]{0, 1, 2}, inputHeaders()));

        final var rawOutput = driver.createOutputTopic("rawOutput", new StringDeserializer(), new ByteArrayDeserializer());
        final var output = rawOutput.readRecord();
        assertThat(output.value()).containsExactly(0, 1, 2);
        // The value bytes are written as they came in, so their schema id headers stay. The key is a string.
        assertThat(names(output.headers())).containsExactly("traceparent",
                "apicurio.value.globalId", "apicurio.value.contentId", "apicurio.value.contentHash",
                "apicurio.value.msgType", "apicurio.protobuf.type", "__value_schema_id", RENAMED_HEADER, "user-header");
    }

    @KSMLTest(topology = "pipelines/test-schema-id-headers.yaml", schemaDirectory = "schemas")
    void repartitionTopicGetsNoCopiedSchemaIdHeaders() {
        events.pipeInput(new TestRecord<>("sensor1", "42", inputHeaders()));

        // A copied __value_schema_id on the repartition topic would make the reader after it use a wrong schema
        final var prefixOutput = driver.createOutputTopic("prefixOutput", new StringDeserializer(), new ByteArrayDeserializer());
        final var output = prefixOutput.readRecord();
        assertThat(output.value()).isNotEmpty();
        assertThat(names(output.headers())).containsExactly("traceparent", "user-header");
    }

    @KSMLTest(topology = "pipelines/test-schema-id-headers.yaml", schemaDirectory = "schemas")
    void groupByKeyRepartitionTopicGetsNoCopiedSchemaIdHeaders() {
        events.pipeInput(new TestRecord<>("sensor1", "42", inputHeaders()));

        final var groupedOutput = driver.createOutputTopic("groupedOutput", new StringDeserializer(), new ByteArrayDeserializer());
        final var output = groupedOutput.readRecord();
        assertThat(output.key()).isEqualTo("sensor1-grouped");
        assertThat(output.value()).isNotEmpty();
    }

    @KSMLTest(topology = "pipelines/test-schema-id-headers-key-change.yaml", schemaDirectory = "schemas", topologyOptimization = StreamsConfig.NO_OPTIMIZATION)
    void repartitionTopicAfterKeyChangeGetsNoCopiedSchemaIdHeaders() {
        checkRepartitionTopicsAfterKeyChange();
    }

    @KSMLTest(topology = "pipelines/test-schema-id-headers-key-change.yaml", schemaDirectory = "schemas", topologyOptimization = StreamsConfig.OPTIMIZE)
    void repartitionTopicAfterKeyChangeGetsNoCopiedSchemaIdHeadersWithOptimization() {
        // The optimizer moves the header step of groupByKey behind the repartition topic, but not the one before
        // the key change
        checkRepartitionTopicsAfterKeyChange();
    }

    // One record through selectKey, transformKey with a store, map, flatMap, convertKey, convertKeyValue and
    // toStream with a mapper, each followed by a groupByKey
    private void checkRepartitionTopicsAfterKeyChange() {
        events.pipeInput(new TestRecord<>("sensor1", "42", inputHeaders()));
        driver.createInputTopic("eventsTable", new StringSerializer(), new StringSerializer())
                .pipeInput(new TestRecord<>("sensor1", "42", inputHeaders()));

        final var repartitionTopics = driver.producedTopicNames().stream().filter(topic -> topic.endsWith("-repartition")).toList();
        assertThat(repartitionTopics).hasSize(7);
        for (final var topic : repartitionTopics) {
            final var records = driver.createOutputTopic(topic, new ByteArrayDeserializer(), new ByteArrayDeserializer()).readRecordsToList();
            assertThat(records).as(topic).hasSize(1);
            assertThat(names(records.getFirst().headers())).as(topic).containsExactly("traceparent", "user-header");
        }

        // A copied __value_schema_id would make the reader after the repartition topic fail
        final var groupedOutput = driver.createOutputTopic("groupedOutput", new StringDeserializer(), new ByteArrayDeserializer());
        assertThat(groupedOutput.readKeyValuesToMap()).containsOnlyKeys("sensor1-selectKey", "sensor1-transformKey",
                "sensor1-map", "sensor1-flatMap", "sensor1");
        final var countOutput = driver.createOutputTopic("countOutput", new StringDeserializer(), new LongDeserializer());
        assertThat(countOutput.readKeyValuesToMap()).containsExactly(Map.entry("sensor1-toStream", 1L));
    }

    private static Headers inputHeaders() {
        final var headers = new RecordHeaders();
        headers.add("traceparent", "00-trace-span-01".getBytes(StandardCharsets.UTF_8));
        SCHEMA_ID_HEADERS.forEach(name -> headers.add(name, STALE));
        headers.add("user-header", "kept".getBytes(StandardCharsets.UTF_8));
        return headers;
    }

    private static List<String> names(Headers headers) {
        return Arrays.stream(headers.toArray()).map(Header::key).toList();
    }
}
