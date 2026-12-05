package io.axual.ksml.data.notation;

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

import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufInternalHeader;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.InternalTopics;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.spy;

/**
 * A table read from a Protobuf topic, with topology optimization, and a global table. Kafka Streams restores both
 * stores from their input topic, so the stores must keep the registry format of that topic and not KSML's own header.
 */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ProtobufSourceTopicStoresTest {
    private static final String APP_ID = "app";
    private static final String CUSTOMER_PROTO = """
            syntax = "proto3";
            package source;
            message SourceCustomer { string name = 1; }
            """;
    private static final String REGION_PROTO = """
            syntax = "proto3";
            package source;
            message SourceRegion { string name = 1; }
            """;
    private static final String DEFINITION = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: json
              out:
                topic: out
                keyType: string
                valueType: string
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: protobuf:SourceCustomer
            globalTables:
              regions:
                topic: regions
                keyType: string
                valueType: protobuf:SourceRegion
            pipelines:
              enrich_orders:
                from: orders
                via:
                  - type: join
                    table: customers
                    valueJoiner:
                      resultType: json
                      expression: '{"customer": value2["name"], "region": value1["region"]}'
                  - type: join
                    globalTable: regions
                    mapper:
                      resultType: string
                      expression: value["region"]
                    valueJoiner:
                      resultType: string
                      expression: value1["customer"] + " " + value2["name"]
                to: out
            """;

    private final MockApicurioSchemaRegistryClient registryClient = spy(new MockApicurioSchemaRegistryClient());
    private final List<Write> writes = new CopyOnWriteArrayList<>();
    private Notation protobufNotation;

    @TempDir
    Path schemaDirectory;
    @TempDir
    Path stateDirectory;

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeEach
    void setUp() throws Exception {
        Files.writeString(schemaDirectory.resolve("SourceCustomer.proto"), CUSTOMER_PROTO);
        Files.writeString(schemaDirectory.resolve("SourceRegion.proto"), REGION_PROTO);
        final var context = ExecutionContext.INSTANCE;
        context.schemaLibrary().schemaDirectory(schemaDirectory.toString());
        final var jsonNotation = new JsonNotation();
        context.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        context.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
        final var notationContext = new NotationContext(ProtobufNotation.NOTATION_NAME, null, null, null, null,
                registryClient.configs(), context.internalTopicNames());
        protobufNotation = new ApicurioProtobufNotationProvider(registryClient).createNotation(notationContext);
        context.notationLibrary().register(ProtobufNotation.NOTATION_NAME, protobufNotation);
        context.serdeWrapper(RecordingSerde::new);
    }

    @AfterEach
    void tearDown() {
        ExecutionContext.INSTANCE.serdeWrapper(null);
        ExecutionContext.INSTANCE.internalTopicNames().set(null);
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
    }

    @Test
    void keepsTheRegistryFormatInTheStoresOfATableAndAGlobalTable() {
        try (final var generator = new TopologyGenerator(APP_ID, StreamsConfig.OPTIMIZE, PythonContextConfig.builder().build())) {
            final var definition = new TopologyDefinitionParser("test")
                    .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(DEFINITION, JsonNode.class), "test"));
            final var topology = generator.create(new StreamsBuilder(), Map.<String, TopologyDefinition>of("definition", definition));
            final var internalTopics = InternalTopics.serdeNamesOf(topology.describe(), APP_ID);
            ExecutionContext.INSTANCE.internalTopicNames().set(internalTopics);
            assertThat(internalTopics).doesNotContain("customers", "regions");

            final var props = new Properties();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
            props.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
            try (final var driver = new TopologyTestDriver(topology, props)) {
                final var customers = driver.createInputTopic("customers", new StringSerializer(), new ByteArraySerializer());
                customers.pipeInput("c1", registryBytes("customers", CUSTOMER_PROTO, "SourceCustomer", "Alice"));
                final var regions = driver.createInputTopic("regions", new StringSerializer(), new ByteArraySerializer());
                regions.pipeInput("r1", registryBytes("regions", REGION_PROTO, "SourceRegion", "North"));
                final var orders = driver.createInputTopic("orders", new StringSerializer(), new StringSerializer());
                orders.pipeInput("c1", "{\"region\": \"r1\"}");

                final var out = driver.createOutputTopic("out", new StringDeserializer(), new StringDeserializer()).readKeyValuesToList();
                assertThat(out).containsExactly(KeyValue.pair("c1", "Alice North"));
                assertThat(driver.producedTopicNames()).noneMatch(topic -> topic.endsWith("-changelog"));
            }
        }

        // The stores write with the name of their input topic, in the registry format (magic byte 0x00)
        assertThat(writes).extracting(Write::topic).contains("customers", "regions");
        assertThat(writes).filteredOn(write -> write.topic().equals("customers") || write.topic().equals("regions"))
                .allSatisfy(write -> assertThat(write.firstByte()).isZero().isNotEqualTo(ProtobufInternalHeader.MARKER));
    }

    // Made with the notation's own serde, not the wrapped one, so these writes are not recorded
    private byte[] registryBytes(String topic, String proto, String message, String name) {
        final var type = new StructType(new ProtobufDescriptorSchemaMapper()
                .toDataSchema(ProtoFileParser.parse(Map.of("input.proto", proto), "input.proto").findMessageTypeByName(message)));
        final var struct = new DataStruct(type.schema());
        struct.put("name", new DataString(name));
        return protobufNotation.serde(type, false).serializer().serialize(topic, struct);
    }

    private record Write(String topic, byte firstByte) {
    }

    // Records the topic name and the first byte of every value that a Protobuf serde writes
    private class RecordingSerde implements Serde<Object> {
        private final Serde<Object> inner;

        RecordingSerde(Serde<Object> inner) {
            this.inner = inner;
        }

        @Override
        public Serializer<Object> serializer() {
            final var serializer = inner.serializer();
            return new Serializer<>() {
                @Override
                public byte[] serialize(String topic, Object data) {
                    return remember(topic, data, serializer.serialize(topic, data));
                }

                @Override
                public byte[] serialize(String topic, Headers headers, Object data) {
                    return remember(topic, data, serializer.serialize(topic, headers, data));
                }
            };
        }

        private byte[] remember(String topic, Object data, byte[] bytes) {
            if (data instanceof DataStruct && bytes != null && bytes.length > 0) writes.add(new Write(topic, bytes[0]));
            return bytes;
        }

        @Override
        public Deserializer<Object> deserializer() {
            return inner.deserializer();
        }
    }
}
