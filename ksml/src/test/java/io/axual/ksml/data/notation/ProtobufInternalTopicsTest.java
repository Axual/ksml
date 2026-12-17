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
import io.axual.ksml.generator.ProtobufInternalTopics;
import io.axual.ksml.generator.ProtobufInternalTopics.Kind;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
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
import org.apache.kafka.streams.test.TestRecord;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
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
    // The other operations that make repartition topics, each in a pipeline of its own
    private static final String MORE_OPERATIONS = """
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
            stores:
              join_this:
                type: window
                keyType: protobuf:InternalOrderKey
                valueType: protobuf:InternalOrder
                windowSize: 20s
                retention: 20s
                retainDuplicates: true
              join_other:
                type: window
                keyType: protobuf:InternalOrderKey
                valueType: protobuf:InternalOrder
                windowSize: 20s
                retention: 20s
                retainDuplicates: true
              outer_this:
                type: window
                keyType: protobuf:InternalOrderKey
                valueType: protobuf:InternalOrder
                windowSize: 20s
                retention: 20s
                retainDuplicates: true
              outer_other:
                type: window
                keyType: protobuf:InternalOrderKey
                valueType: protobuf:InternalOrder
                windowSize: 20s
                retention: 20s
                retainDuplicates: true
            functions:
              order_key:
                type: keyTransformer
                resultType: protobuf:InternalOrderKey
                expression: '{"id": value["customer"]}'
              joined_order:
                type: valueJoiner
                resultType: protobuf:InternalOrder
                expression: '{"id": "joined", "customer": "c", "amount": 1}'
              to_strings:
                type: keyValueTransformer
                resultType: (string,string)
                expression: (key["id"], "done")
            pipelines:
              stream_group_by:
                from: orders
                via:
                  - type: transformValue
                    mapper:
                      resultType: protobuf:InternalOrder
                      expression: '{"id": key, "customer": value["customer"], "amount": value["amount"]}'
                  - type: groupBy
                    mapper:
                      resultType: protobuf:InternalOrderKey
                      expression: '{"id": value["customer"]}'
                  - type: count
                    store:
                      name: stream_group_counts
                      type: keyValue
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: counts
              table_group_by:
                from: customers
                via:
                  - type: groupBy
                    mapper:
                      resultType: (protobuf:InternalOrderKey,protobuf:InternalOrder)
                      expression: '({"id": key}, {"id": key, "customer": key, "amount": 1})'
                  - type: count
                    store:
                      name: table_group_counts
                      type: keyValue
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: counts
              repartition_orders:
                from: orders
                via:
                  - type: transformKeyValue
                    mapper:
                      resultType: (protobuf:InternalOrderKey,protobuf:InternalOrder)
                      expression: '({"id": key}, {"id": key, "customer": value["customer"], "amount": value["amount"]})'
                  - type: repartition
                  - type: transformKeyValue
                    mapper: to_strings
                to: out
              customers_by_key:
                from: customers
                via:
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: protobuf:InternalOrderKey
                      expression: '{"id": key}'
                  - type: toTable
                    store:
                      name: customers_by_key_store
                      type: keyValue
                as: keyed_customers
              stream_table_join:
                from: orders
                via:
                  - type: transformKey
                    mapper: order_key
                  - type: join
                    table: keyed_customers
                    valueJoiner: joined_order
                  - type: transformKeyValue
                    mapper: to_strings
                to: out
              orders_by_customer:
                from: orders
                via:
                  - type: transformKey
                    mapper: order_key
                as: keyed_orders
              stream_join:
                from: orders
                via:
                  - type: transformKey
                    mapper: order_key
                  - type: join
                    stream: keyed_orders
                    valueJoiner: joined_order
                    timeDifference: 10s
                    grace: 0s
                    thisStore: join_this
                    otherStore: join_other
                  - type: transformKeyValue
                    mapper: to_strings
                to: out
              stream_outer_join:
                from: orders
                via:
                  - type: transformKey
                    mapper: order_key
                  - type: outerJoin
                    stream: keyed_orders
                    valueJoiner: joined_order
                    timeDifference: 10s
                    grace: 0s
                    thisStore: outer_this
                    otherStore: outer_other
                  - type: transformKeyValue
                    mapper: to_strings
                to: out
            """;
    private static final String WITHOUT_PROTOBUF = """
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
                  - type: groupBy
                    mapper:
                      resultType: string
                      expression: value["customer"]
                  - type: count
                  - type: toStream
                to: counts
              enrich_orders:
                from: orders
                via:
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: value["customer"]
                  - type: join
                    table: customers
                    valueJoiner:
                      resultType: string
                      expression: value2["name"]
                to: out
            """;

    // Counts per Protobuf key, once with the store only and once through a repartition topic
    private static final String COUNT_PER_KEY = """
            streams:
              keyed_orders:
                topic: keyed_orders
                keyType: protobuf:InternalOrderKey
                valueType: string
              counts_by_key:
                topic: counts_by_key
                keyType: string
                valueType: long
              counts_by_grouping:
                topic: counts_by_grouping
                keyType: string
                valueType: long
            pipelines:
              count_by_key:
                from: keyed_orders
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: counts_by_key
              count_by_grouping:
                from: keyed_orders
                via:
                  - type: groupBy
                    mapper:
                      resultType: protobuf:InternalOrderKey
                      expression: key
                  - type: count
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: counts_by_grouping
            """;
    // A table with a store, named after its topic; with topology.optimization: all the input topic is its changelog
    private static final String TABLE_PER_KEY = """
            tables:
              keyed_table:
                topic: keyed_orders
                keyType: protobuf:InternalOrderKey
                valueType: string
                store:
                  type: keyValue
            streams:
              table_rows:
                topic: table_rows
                keyType: string
                valueType: string
            pipelines:
              table_to_stream:
                from: keyed_table
                via:
                  - type: toStream
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: table_rows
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

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = StreamsConfig.OPTIMIZE)
    void countsKeysWithOtherUnknownFieldsAsOneKey(String optimization) {
        runWithKeys(COUNT_PER_KEY, optimization, driver -> {
            final var expected = List.of(KeyValue.pair("a", 1L), KeyValue.pair("a", 2L), KeyValue.pair("a", 3L));
            for (final var topic : List.of("counts_by_key", "counts_by_grouping")) {
                assertThat(driver.createOutputTopic(topic, new StringDeserializer(), new LongDeserializer()).readKeyValuesToList())
                        .as(topic).isEqualTo(expected);
            }
        });
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = StreamsConfig.OPTIMIZE)
    void keepsKeysWithOtherUnknownFieldsAsOneRowOfATable(String optimization) {
        runWithKeys(TABLE_PER_KEY, optimization, driver -> {
            final KeyValueStore<Object, Object> store = driver.getKeyValueStore("keyed_orders");
            final var rows = new ArrayList<KeyValue<Object, Object>>();
            store.all().forEachRemaining(rows::add);
            assertThat(rows).singleElement().satisfies(row -> {
                assertThat(((DataStruct) row.key).get("id")).isEqualTo(new DataString("a"));
                assertThat(row.value).isEqualTo("3");
            });
        });
    }

    // Pipes one key from a producer with the old key message and two from a producer that added a field to it
    private void runWithKeys(String definition, String optimization, Consumer<TopologyTestDriver> check) {
        final var oldKey = keySerde(KEY_PROTO);
        final var newKey = keySerde(KEY_PROTO.replace("string id = 1;", "string id = 1; string region = 2;"));
        try (final var generator = new TopologyGenerator(APP_ID, optimization, PythonContextConfig.builder().build())) {
            final var topology = generator.create(new StreamsBuilder(), Map.<String, TopologyDefinition>of("definition", parseDefinition(definition)));
            ExecutionContext.INSTANCE.internalTopicNames().set(InternalTopics.serdeNamesOf(topology.describe(), APP_ID)
                    .stream().map(name -> PREFIX + name).toList());
            final var props = new Properties();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, APP_ID);
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
            props.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
            try (final var driver = new TopologyTestDriver(topology, props)) {
                final var input = driver.createInputTopic("keyed_orders", new ByteArraySerializer(), new StringSerializer());
                input.pipeInput(oldKey.apply(Map.of("id", "a")), "1");
                input.pipeInput(newKey.apply(Map.of("id", "a", "region", "eu")), "2");
                input.pipeInput(newKey.apply(Map.of("id", "a", "region", "us")), "3");
                check.accept(driver);
            }
        }
    }

    // Writes a key with the registry, as a producer with this version of the key message does
    private Function<Map<String, String>, byte[]> keySerde(String proto) {
        final var descriptor = ProtoFileParser.parse(Map.of("key.proto", proto), "key.proto").findMessageTypeByName("InternalOrderKey");
        final var type = new StructType(new ProtobufDescriptorSchemaMapper().toDataSchema(descriptor));
        final var notationContext = new NotationContext(ProtobufNotation.NOTATION_NAME, null, null, null, null, registryClient.configs());
        final var serializer = new ApicurioProtobufNotationProvider(registryClient).createNotation(notationContext).serde(type, true).serializer();
        return fields -> {
            final var struct = new DataStruct(type.schema());
            fields.forEach((name, value) -> struct.put(name, new DataString(value)));
            return serializer.serialize(PREFIX + "keyed_orders", struct);
        };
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

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = StreamsConfig.OPTIMIZE)
    void listsTheInternalTopicsWithProtobufKeysOrValues(String optimization) {
        run(DEFINITION, optimization, true, (generator, driver) -> {
            // The foreign key join topics are not listed: their records are wrapped by Kafka Streams
            assertThat(generator.protobufInternalTopics()).containsExactly(
                    new ProtobufInternalTopics.Topic(APP_ID + "-order_counts-changelog", true, false),
                    new ProtobufInternalTopics.Topic(APP_ID + "-test_count_orders_groupByKey-repartition", true, false),
                    new ProtobufInternalTopics.Topic(APP_ID + "-test_enrich_orders_toTable-changelog", true, true),
                    new ProtobufInternalTopics.Topic(APP_ID + "-test_enrich_orders_toTable-repartition", true, false));
            assertListedSidesStartWithTheMarker(generator, driver);
        });
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = StreamsConfig.OPTIMIZE)
    void listsTheRepartitionTopicsOfTheOtherOperations(String optimization) {
        run(MORE_OPERATIONS, optimization, true, (generator, driver) -> {
            // A table groupBy writes old and new values together, and the join stores keep the JSON input values
            final var expected = new ArrayList<>(List.of(
                    topic("customers_by_key_store-changelog", true, false),
                    topic("join_other-changelog", true, false),
                    topic("join_this-changelog", true, false),
                    topic("outer_other-changelog", true, false),
                    topic("outer_this-changelog", true, false),
                    topic("stream_group_counts-changelog", true, false),
                    topic("table_group_counts-changelog", true, false),
                    topic("test_customers_by_key_toTable-repartition", true, false),
                    topic("test_repartition_orders_repartition-repartition", true, true),
                    topic("test_stream_group_by_groupBy-repartition", true, true),
                    topic("test_stream_join_join-left-repartition", true, false),
                    topic("test_stream_join_join-right-repartition", true, false),
                    topic("test_stream_outer_join_outerJoin-left-repartition", true, false),
                    topic("test_stream_outer_join_outerJoin-right-repartition", true, false),
                    topic("test_stream_table_join_join-repartition", true, false),
                    topic("test_table_group_by_groupBy-repartition", true, false)));
            // With optimization, both joins read keyed_orders through the repartition topic of the first join
            if (optimization != null) expected.remove(topic("test_stream_outer_join_outerJoin-right-repartition", true, false));
            assertThat(generator.protobufInternalTopics()).containsExactlyElementsOf(expected);
            assertListedSidesStartWithTheMarker(generator, driver);
        });
    }

    @Test
    void listsTheChangelogTopicsOfJoinStoresThatAreNotDeclared() {
        final var withoutOuterStores = MORE_OPERATIONS
                .replaceFirst("(?s)  outer_this:.*?retainDuplicates: true\n", "")
                .replaceFirst("(?s)  outer_other:.*?retainDuplicates: true\n", "")
                .replace("        thisStore: outer_this\n        otherStore: outer_other\n", "");
        assertThat(withoutOuterStores).doesNotContain("outer_this").doesNotContain("outer_other");
        run(withoutOuterStores, null, true, (generator, driver) -> {
            // Kafka Streams names the stores after the operation, and they keep the JSON input values
            assertThat(generator.protobufInternalTopics()).contains(
                    topic("test_stream_outer_join_outerJoin-outer-this-join-store-changelog", true, false),
                    topic("test_stream_outer_join_outerJoin-outer-other-join-store-changelog", true, false));
            assertListedSidesStartWithTheMarker(generator, driver);
        });
    }

    @Test
    void listsTheProtobufStateWithItsDescriptors() {
        run(DEFINITION, null, true, (generator, driver) -> {
            final var state = generator.protobufState();
            assertThat(state).extracting(ProtobufInternalTopics.State::kind, ProtobufInternalTopics.State::name, ProtobufInternalTopics.State::topic)
                    .containsExactly(
                            tuple(Kind.STORE, "order_counts", APP_ID + "-order_counts-changelog"),
                            tuple(Kind.TOPIC, "test_count_orders_groupByKey-repartition", APP_ID + "-test_count_orders_groupByKey-repartition"),
                            tuple(Kind.STORE, "test_enrich_orders_toTable", APP_ID + "-test_enrich_orders_toTable-changelog"),
                            tuple(Kind.TOPIC, "test_enrich_orders_toTable-repartition", APP_ID + "-test_enrich_orders_toTable-repartition"));
            assertThat(state.get(0).key().getFullName()).isEqualTo("internal.InternalOrderKey");
            assertThat(state.get(0).value()).isNull();
            assertThat(state.get(2).value().getFullName()).isEqualTo("internal.InternalOrder");
        });
    }

    @Test
    void listsAStoreWithoutChangelogThatKeepsLocalFiles() {
        final var localStore = DEFINITION.replace("      name: order_counts\n",
                "      name: order_counts\n          persistent: true\n          logging: false\n");
        assertThat(localStore).contains("logging: false");
        run(localStore, null, true, (generator, driver) -> {
            assertThat(generator.protobufInternalTopics()).noneMatch(topic -> topic.name().contains("order_counts"));
            // The check finds its old state by its local files only
            assertThat(generator.protobufState()).filteredOn(entry -> entry.name().equals("order_counts")).singleElement()
                    .satisfies(entry -> {
                        assertThat(entry.kind()).isEqualTo(Kind.STORE);
                        assertThat(entry.topic()).isNull();
                        assertThat(entry.key().getFullName()).isEqualTo("internal.InternalOrderKey");
                    });
        });
    }

    @Test
    void listsTheBufferOfASuppressAsStateButNotAsATopic() {
        final var withSuppress = DEFINITION.replace("      - type: toTable\n",
                "      - type: toTable\n      - type: suppress\n        until: timeLimit\n        duration: 10s\n");
        assertThat(withSuppress).contains("type: suppress");
        run(withSuppress, null, true, (generator, driver) -> {
            final var buffer = APP_ID + "-test_enrich_orders_suppress-store-changelog";
            assertThat(driver.producedTopicNames()).contains(buffer);
            // The buffer keeps more than the record in its changelog, so the runner must not read its first byte
            assertThat(generator.protobufInternalTopics()).noneMatch(topic -> topic.name().equals(buffer));
            assertThat(generator.protobufState()).filteredOn(entry -> entry.kind() == Kind.BUFFER).singleElement()
                    .satisfies(entry -> {
                        assertThat(entry.name()).isEqualTo("test_enrich_orders_suppress-store");
                        assertThat(entry.topic()).isEqualTo(buffer);
                        assertThat(entry.key().getFullName()).isEqualTo("internal.InternalOrderKey");
                        assertThat(entry.value().getFullName()).isEqualTo("internal.InternalOrder");
                    });
        });
    }

    @Test
    void listsNoTopicsWithoutProtobuf() {
        run(WITHOUT_PROTOBUF, null, true, (generator, driver) -> {
            assertThat(driver.producedTopicNames()).anyMatch(topic -> topic.endsWith("-repartition"));
            assertThat(generator.protobufInternalTopics()).isEmpty();
            assertListedSidesStartWithTheMarker(generator, driver);
        });
    }

    private static ProtobufInternalTopics.Topic topic(String shortName, boolean protobufKey, boolean protobufValue) {
        return new ProtobufInternalTopics.Topic(APP_ID + "-" + shortName, protobufKey, protobufValue);
    }

    // The runner reads the first byte of the listed sides, so it must be the marker of this version. A repartition or
    // changelog topic with keys that start with the marker must be listed.
    private static void assertListedSidesStartWithTheMarker(TopologyGenerator generator, TopologyTestDriver driver) {
        for (final var topic : generator.protobufInternalTopics()) {
            assertThat(records(driver, topic.name())).as(topic.name()).isNotEmpty().allSatisfy(rec -> {
                if (topic.protobufKey()) assertThat(rec.key()[0]).as("key on " + topic.name()).isEqualTo(ProtobufInternalHeader.MARKER);
                if (topic.protobufValue()) assertThat(rec.value()[0]).as("value on " + topic.name()).isEqualTo(ProtobufInternalHeader.MARKER);
            });
        }
        final var listedKeys = generator.protobufInternalTopics().stream().filter(ProtobufInternalTopics.Topic::protobufKey).map(ProtobufInternalTopics.Topic::name).toList();
        driver.producedTopicNames().stream()
                .filter(name -> name.startsWith(APP_ID + "-") && (name.endsWith("-repartition") || name.endsWith("-changelog")))
                .filter(name -> !listedKeys.contains(name))
                .forEach(name -> assertThat(records(driver, name)).as(name)
                        .noneMatch(rec -> rec.key() != null && rec.key().length > 0 && rec.key()[0] == ProtobufInternalHeader.MARKER));
    }

    private static List<TestRecord<byte[], byte[]>> records(TopologyTestDriver driver, String topic) {
        return driver.createOutputTopic(topic, new ByteArrayDeserializer(), new ByteArrayDeserializer()).readRecordsToList();
    }

    private static TopologyDefinition parseDefinition(String definition) {
        return new TopologyDefinitionParser("test")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(definition, JsonNode.class), "test"));
    }

    private void run(boolean fillTheList, Consumer<TopologyTestDriver> check) {
        run(DEFINITION, null, fillTheList, (_, driver) -> check.accept(driver));
    }

    private void run(String definition, String optimization, boolean fillTheList, BiConsumer<TopologyGenerator, TopologyTestDriver> check) {
        try (final var generator = new TopologyGenerator(APP_ID, optimization, PythonContextConfig.builder().build())) {
            final var topology = generator.create(new StreamsBuilder(), Map.<String, TopologyDefinition>of("definition", parseDefinition(definition)));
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
                check.accept(generator, driver);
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
