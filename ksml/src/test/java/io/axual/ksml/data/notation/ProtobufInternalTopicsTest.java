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

import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorIds;
import io.axual.ksml.data.notation.protobuf.ProtobufInternalHeader;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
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
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * A stateful pipeline that keeps Protobuf records on its repartition topics, in a store and in a foreign key join,
 * with the topic pattern {@code tenant-{topic}}. The user topics are JSON, so every Protobuf record is internal.
 */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ProtobufInternalTopicsTest {
    private static final String APP_ID = "app";
    private static final String PREFIX = "tenant-";
    private static final String ORDER_PROTO = """
            syntax = "proto3";
            package internal;
            message InternalOrder { string id = 1; string customer = 2; int64 amount = 3; }
            """;
    private static final String KEY_PROTO = """
            syntax = "proto3";
            package internal;
            message InternalOrderKey { string id = 1; }
            """;
    private static final String DEFINITION = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: json
              counts:
                topic: counts
                keyType: string
                valueType: long
              out:
                topic: out
                keyType: string
                valueType: string
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: json
            pipelines:
              count_orders:
                from: orders
                via:
                  - type: transformKeyValue
                    mapper:
                      resultType: (protobuf:InternalOrderKey,protobuf:InternalOrder)
                      expression: '({"id": value["customer"]}, {"id": key, "customer": value["customer"], "amount": value["amount"]})'
                  - type: groupByKey
                  - type: count
                    store:
                      name: order_counts
                      type: keyValue
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: counts
              enrich_orders:
                from: orders
                via:
                  - type: transformKeyValue
                    mapper:
                      resultType: (protobuf:InternalOrderKey,protobuf:InternalOrder)
                      expression: '({"id": key}, {"id": key, "customer": value["customer"], "amount": value["amount"]})'
                  - type: toTable
                  - type: join
                    table: customers
                    foreignKeyExtractor:
                      resultType: string
                      expression: value["customer"]
                    valueJoiner:
                      resultType: string
                      expression: value1["id"] + " " + value2["name"]
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: out
            """;

    private static final Map<String, String> AUTO_REGISTRATION_OFF = Map.of(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, "false");

    private final MockApicurioSchemaRegistryClient registryClient = spy(new MockApicurioSchemaRegistryClient());

    @TempDir
    Path schemaDirectory;
    @TempDir
    Path stateDirectory;

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeEach
    void setUp() throws Exception {
        Files.writeString(schemaDirectory.resolve("InternalOrder.proto"), ORDER_PROTO);
        Files.writeString(schemaDirectory.resolve("InternalOrderKey.proto"), KEY_PROTO);
        final var context = ExecutionContext.INSTANCE;
        context.schemaLibrary().schemaDirectory(schemaDirectory.toString());
        final var jsonNotation = new JsonNotation();
        context.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        context.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
        registerProtobufNotation(registryClient.configs());
        context.serdeWrapper(PrefixingSerde::new);
    }

    private void registerProtobufNotation(Map<String, String> serdeConfigs) {
        final var context = ExecutionContext.INSTANCE;
        final var notationContext = new NotationContext(ProtobufNotation.NOTATION_NAME, null, null, null, null,
                serdeConfigs, context.internalTopicNames());
        context.notationLibrary().register(ProtobufNotation.NOTATION_NAME,
                new ApicurioProtobufNotationProvider(registryClient).createNotation(notationContext));
    }

    @AfterEach
    void tearDown() {
        ExecutionContext.INSTANCE.serdeWrapper(null);
        ExecutionContext.INSTANCE.internalTopicNames().set(null);
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
    }

    @Test
    void writesInternalTopicsAndStoresWithoutTheRegistry() {
        run(true, driver -> {
            verifyNoInteractions(registryClient);

            assertThat(output(driver, "out")).containsExactly(KeyValue.pair("o1", "o1 Alice"), KeyValue.pair("o2", "o2 Alice"));
            final var counts = driver.createOutputTopic("counts", new StringDeserializer(), new LongDeserializer()).readKeyValuesToList();
            assertThat(counts).containsExactly(KeyValue.pair("c1", 1L), KeyValue.pair("c1", 2L));

            final var orderId = ProtobufDescriptorIds.keep(ProtoFileParser.parse(Map.of("order.proto", ORDER_PROTO), "order.proto")
                    .findMessageTypeByName("InternalOrder"));
            final var repartitionTopics = driver.producedTopicNames().stream().filter(t -> t.endsWith("-repartition")).toList();
            assertThat(repartitionTopics).hasSize(2);
            for (final var topic : repartitionTopics) {
                for (final var rec : driver.createOutputTopic(topic, new ByteArrayDeserializer(), new ByteArrayDeserializer()).readRecordsToList()) {
                    assertThat(rec.key()[0]).as("key on " + topic).isEqualTo(ProtobufInternalHeader.MARKER);
                    assertThat(rec.value()[0]).as("value on " + topic).isEqualTo(ProtobufInternalHeader.MARKER);
                    assertThat(Arrays.copyOfRange(rec.value(), 1, 9)).as("descriptor id on " + topic)
                            .isEqualTo(ByteBuffer.allocate(Long.BYTES).putLong(orderId).array());
                }
            }

            final var changelog = APP_ID + "-order_counts-changelog";
            assertThat(driver.producedTopicNames()).contains(changelog);
            for (final var rec : driver.createOutputTopic(changelog, new ByteArrayDeserializer(), new ByteArrayDeserializer()).readRecordsToList()) {
                assertThat(rec.key()[0]).isEqualTo(ProtobufInternalHeader.MARKER);
            }

            final KeyValueStore<Object, Object> store = driver.getKeyValueStore("order_counts");
            final var entries = new ArrayList<KeyValue<Object, Object>>();
            store.all().forEachRemaining(entries::add);
            assertThat(entries).singleElement().satisfies(entry -> {
                assertThat(((DataStruct) entry.key).get("id")).isEqualTo(new DataString("c1"));
                assertThat(entry.value).isEqualTo(2L);
            });
        });
    }

    @Test
    void worksWithAutoRegistrationOff() {
        registerProtobufNotation(AUTO_REGISTRATION_OFF);
        run(true, driver -> {
            verifyNoInteractions(registryClient);
            assertThat(output(driver, "out")).containsExactly(KeyValue.pair("o1", "o1 Alice"), KeyValue.pair("o2", "o2 Alice"));
            final var counts = driver.createOutputTopic("counts", new StringDeserializer(), new LongDeserializer()).readKeyValuesToList();
            assertThat(counts).containsExactly(KeyValue.pair("c1", 1L), KeyValue.pair("c1", 2L));
        });
    }

    @Test
    void failsWithAutoRegistrationOffWhenTheTopicIsNotOnTheList() {
        // Shows that the test above would fail if an internal topic went through the registry
        registerProtobufNotation(AUTO_REGISTRATION_OFF);
        assertThatThrownBy(() -> run(false, driver -> verifyNoInteractions(registryClient)))
                .hasStackTraceContaining("Could not resolve artifact reference");
    }

    @Test
    void usesTheRegistryWhenTheTopicIsNotOnTheList() {
        run(false, driver -> verify(registryClient, atLeastOnce())
                .createSchema(any(), any(), any(), any(), any(), anyBoolean(), any(), any()));
    }

    private void run(boolean fillTheList, Consumer<TopologyTestDriver> check) {
        try (final var generator = new TopologyGenerator(APP_ID, null, PythonContextConfig.builder().build())) {
            final var definition = new TopologyDefinitionParser("test")
                    .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(DEFINITION, JsonNode.class), "test"));
            final var topology = generator.create(new StreamsBuilder(), Map.<String, TopologyDefinition>of("definition", definition));
            if (fillTheList) {
                ExecutionContext.INSTANCE.internalTopicNames().set(InternalTopics.serdeNamesOf(topology.describe(), APP_ID)
                        .stream().map(name -> PREFIX + name).toList());
            }
            final var props = new Properties();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
            props.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
            try (final var driver = new TopologyTestDriver(topology, props)) {
                clearInvocations(registryClient);
                final var customers = driver.createInputTopic("customers", new StringSerializer(), new StringSerializer());
                customers.pipeInput("c1", "{\"name\": \"Alice\"}");
                final var orders = driver.createInputTopic("orders", new StringSerializer(), new StringSerializer());
                orders.pipeInput("o1", "{\"customer\": \"c1\", \"amount\": 10}");
                orders.pipeInput("o2", "{\"customer\": \"c1\", \"amount\": 20}");
                check.accept(driver);
            }
        }
    }

    private static List<KeyValue<String, String>> output(TopologyTestDriver driver, String topic) {
        return driver.createOutputTopic(topic, new StringDeserializer(), new StringDeserializer()).readKeyValuesToList();
    }

    // Gives the inner serde the topic names with a prefix, as the runner does for a topic pattern
    private record PrefixingSerde(Serde<Object> inner) implements Serde<Object> {
        @Override
        public Serializer<Object> serializer() {
            final var serializer = inner.serializer();
            return new Serializer<>() {
                @Override
                public byte[] serialize(String topic, Object data) {
                    return serializer.serialize(PREFIX + topic, data);
                }

                @Override
                public byte[] serialize(String topic, Headers headers, Object data) {
                    return serializer.serialize(PREFIX + topic, headers, data);
                }
            };
        }

        @Override
        public Deserializer<Object> deserializer() {
            final var deserializer = inner.deserializer();
            return new Deserializer<>() {
                @Override
                public Object deserialize(String topic, byte[] data) {
                    return deserializer.deserialize(PREFIX + topic, data);
                }

                @Override
                public Object deserialize(String topic, Headers headers, byte[] data) {
                    return deserializer.deserialize(PREFIX + topic, headers, data);
                }
            };
        }
    }
}
