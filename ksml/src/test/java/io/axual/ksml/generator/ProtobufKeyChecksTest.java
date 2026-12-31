package io.axual.ksml.generator;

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
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.notation.protobuf.ProtobufNotation;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.StreamsBuilder;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A join of Protobuf keys that another app wrote with Protobuf keys that KSML wrote stops the start. */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ProtobufKeyChecksTest {
    private static final String KEY_PROTO = """
            syntax = "proto3";
            package shop;
            message ShopKey { string id = 1; }
            """;

    private static final String STREAM_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
              clicks:
                topic: clicks
                keyType: string
                valueType: json
              out:
                topic: out
                keyType: protobuf:ShopKey
                valueType: json
            pipelines:
              rekey_clicks:
                from: clicks
                via:
                  - type: transformKey
                    name: rekey
                    mapper:
                      resultType: protobuf:ShopKey
                      expression: '{"id": key}'
                as: clicks_by_key
              enrich_orders:
                from: orders
                via:%s
                  - type: join
                    name: enrich
                    stream: clicks_by_key
                    valueJoiner:
                      resultType: json
                      expression: value1
                    timeDifference: 1m
                    grace: 1m
                    thisStore:
                      type: window
                      windowSize: 2m
                      retention: 3m
                      retainDuplicates: true
                    otherStore:
                      type: window
                      windowSize: 2m
                      retention: 3m
                      retainDuplicates: true
                to: out
            """;

    private static final String TABLE_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
              out:
                topic: out
                keyType: protobuf:ShopKey
                valueType: json
            tables:
              customers:
                topic: customers
                keyType: protobuf:ShopKey
                valueType: json
            pipelines:
              enrich_orders:
                from: orders
                via:
                  - type: join
                    name: enrich
                    table: customers
                    valueJoiner:
                      resultType: json
                      expression: value1
                to: out
            """;

    private static final String GLOBAL_TABLE_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: json
              out:
                topic: out
                keyType: string
                valueType: json
            globalTables:
              products:
                topic: products
                keyType: protobuf:ShopKey
                valueType: json
            pipelines:
              enrich_orders:
                from: orders
                via:
                  - type: join
                    name: enrich
                    globalTable: products
                    mapper:
                      resultType: protobuf:ShopKey
                      expression: '{"id": value["product"]}'
                    valueJoiner:
                      resultType: json
                      expression: value1
                to: out
            """;

    // The way out of the global table error: a copy of the topic with a string key
    private static final String GLOBAL_TABLE_ON_A_COPY = """
            streams:
              products_in:
                topic: products_in
                keyType: protobuf:ShopKey
                valueType: json
              products_by_id:
                topic: products_by_id
                keyType: string
                valueType: json
              orders:
                topic: orders
                keyType: string
                valueType: json
              out:
                topic: out
                keyType: string
                valueType: json
            globalTables:
              products:
                topic: products_by_id
                keyType: string
                valueType: json
            pipelines:
              copy_products:
                from: products_in
                via:
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: key["id"]
                to: products_by_id
              enrich_orders:
                from: orders
                via:
                  - type: join
                    name: enrich
                    globalTable: products
                    mapper:
                      resultType: string
                      expression: value["product"]
                    valueJoiner:
                      resultType: json
                      expression: value1
                to: out
            """;

    // The way out of the table error: the table is made from repartitioned keys
    private static final String JOIN_WITH_A_TABLE_MADE_FROM_A_STREAM = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
              customers_stream:
                topic: customers
                keyType: protobuf:ShopKey
                valueType: json
              out:
                topic: out
                keyType: protobuf:ShopKey
                valueType: json
            pipelines:
              customers_table:
                from: customers_stream
                via:
                  - type: repartition
                  - type: toTable
                    store:
                      type: keyValue
                      logging: true
                as: customers
              enrich_orders:
                from: orders
                via:%s
                  - type: join
                    name: enrich
                    table: customers
                    valueJoiner:
                      resultType: json
                      expression: value1
                to: out
            """;

    private static final String FOREIGN_KEY_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
              out:
                topic: out
                keyType: protobuf:ShopKey
                valueType: json
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: json
            pipelines:
              enrich_orders:
                from: orders
                via:%s
                  - type: toTable
                  - type: join
                    name: enrich
                    table: customers
                    foreignKeyExtractor:
                      resultType: string
                      expression: value["customer"]
                    valueJoiner:
                      resultType: json
                      expression: value1
                  - type: toStream
                to: out
            """;

    private static final String FUNCTION_WITH_STORE = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
            tables:
              customers:
                topic: customers
                keyType: protobuf:ShopKey
                valueType: json
                store:
                  type: keyValue
            stores:
              own_store:
                type: keyValue
                keyType: protobuf:ShopKey
                valueType: json
            functions:
              add_customer_name:
                type: forEach
                code: %s.get(key)
                stores:
                  - %s
            pipelines:
              log_orders:
                from: orders
                forEach: add_customer_name
            """;

    private static final String MERGE_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
              clicks:
                topic: clicks
                keyType: string
                valueType: json
              payments:
                topic: payments
                keyType: protobuf:ShopKey
                valueType: json
              out:
                topic: out
                keyType: protobuf:ShopKey
                valueType: json
            pipelines:
              rekey_clicks:
                from: clicks
                via:
                  - type: transformKey
                    name: rekey
                    mapper:
                      resultType: protobuf:ShopKey
                      expression: '{"id": key}'
                as: clicks_by_key
              repartition_payments:
                from: payments
                via:
                  - type: repartition
                as: payments_by_key
              enrich_orders:
                from: orders
                via:
                  - type: merge
                    stream: %s%s
                  - type: join
                    name: enrich
                    stream: %s
                    valueJoiner:
                      resultType: json
                      expression: value1
                    timeDifference: 1m
                    grace: 1m
                    thisStore:
                      type: window
                      windowSize: 2m
                      retention: 3m
                      retainDuplicates: true
                    otherStore:
                      type: window
                      windowSize: 2m
                      retention: 3m
                      retainDuplicates: true
                to: out
            """;

    private static final String PUNCTUATE_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
              payments:
                topic: payments
                keyType: protobuf:ShopKey
                valueType: json
              out:
                topic: out
                keyType: protobuf:ShopKey
                valueType: json
            functions:
              tick:
                type: punctuator
                code: pass
            pipelines:
              repartition_payments:
                from: payments
                via:
                  - type: repartition
                as: payments_by_key
              enrich_orders:
                from: orders
                via:
                  - type: punctuate
                    name: flush
                    interval: 1m
                    punctuationType: wallClockTime
                    punctuator: tick
                  - type: join%s
                    stream: %s
                    valueJoiner:
                      resultType: json
                      expression: value1
                    timeDifference: 1m
                    grace: 1m
                    thisStore:
                      type: window
                      windowSize: 2m
                      retention: 3m
                      retainDuplicates: true
                    otherStore:
                      type: window
                      windowSize: 2m
                      retention: 3m
                      retainDuplicates: true
                to: out
            """;

    private static final String INLINE_TABLE_JOIN_WITH_STORE = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
            functions:
              add_customer_name:
                type: forEach
                code: customer_store.get(key)
                stores:
                  - customer_store
            pipelines:
              enrich_orders:
                from: orders
                via:
                  - type: join
                    name: enrich
                    table:
                      topic: customers
                      keyType: protobuf:ShopKey
                      valueType: json
                      store:
                        name: customer_store
                        type: keyValue
                    valueJoiner:
                      resultType: json
                      expression: value1
                forEach: add_customer_name
            """;

    // A join with a stream made from a table by toStream: the key type of the clicks, the steps before toStream, the
    // mapper of toStream, and the steps of the orders before the join
    private static final String TO_STREAM_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: protobuf:ShopKey
                valueType: json
              clicks:
                topic: clicks
                keyType: %1$s
                valueType: json
              out:
                topic: out
                keyType: protobuf:ShopKey
                valueType: json
            tables:
              customers:
                topic: customers
                keyType: %1$s
                valueType: json
            pipelines:
              rekey:
                from: %2$s
                  - type: toStream
                    name: rekey%3$s
                as: other_by_key
              enrich_orders:
                from: orders
                via:%4$s
                  - type: join
                    name: enrich
                    stream: other_by_key
                    valueJoiner:
                      resultType: json
                      expression: value1
                    timeDifference: 1m
                to: out
            """;
    private static final String FROM_TABLE = "customers\n    via:";
    private static final String FROM_WINDOWED_COUNT = """
            clicks
                via:
                  - type: groupByKey
                  - type: windowByTime
                    windowType: tumbling
                    duration: 1m
                  - type: count""";
    private static final String TO_STREAM_MAPPER = "\n        mapper:\n          resultType: protobuf:ShopKey\n          expression: '{\"id\": %s}'";

    private static final String REPARTITION = "\n      - type: repartition";
    private static final String NAMED = "\n        name: enrich";

    @TempDir
    Path schemaDirectory;

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeEach
    void setUp() throws Exception {
        Files.writeString(schemaDirectory.resolve("ShopKey.proto"), KEY_PROTO);
        final var context = ExecutionContext.INSTANCE;
        context.schemaLibrary().schemaDirectory(schemaDirectory.toString());
        final var jsonNotation = new JsonNotation();
        context.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        context.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
        final var registryClient = new MockApicurioSchemaRegistryClient();
        final var notationContext = new NotationContext(ProtobufNotation.NOTATION_NAME, null, null, null, null,
                registryClient.configs(), context.internalTopicNames());
        context.notationLibrary().register(ProtobufNotation.NOTATION_NAME,
                new ApicurioProtobufNotationProvider(registryClient).createNotation(notationContext));
    }

    @AfterEach
    void tearDown() {
        ExecutionContext.INSTANCE.schemaLibrary().schemaDirectory("");
    }

    @Test
    void stopsAStreamJoinOfSourceKeysWithRepartitionedKeys() {
        assertThatThrownBy(() -> create(STREAM_JOIN.formatted("")))
                .hasMessageContaining("Join 'enrich' can not start: input 'orders' reads Protobuf keys (shop.ShopKey) as another app wrote them, "
                        + "and input 'clicks' gets its keys through the repartition topic of step 'rekey', which KSML writes.")
                .hasMessageContaining("Read 'orders' through a repartition step too, or use a key that is not Protobuf.");
    }

    @Test
    void startsAStreamJoinWithARepartitionOnBothSides() {
        assertThatCode(() -> create(STREAM_JOIN.formatted(REPARTITION))).doesNotThrowAnyException();
    }

    @Test
    void stopsAStreamJoinOfSourceKeysWithKeysFromAToStreamMapper() {
        assertThatThrownBy(() -> create(TO_STREAM_JOIN.formatted("string", FROM_TABLE, TO_STREAM_MAPPER.formatted("key"), "")))
                .hasMessageContaining("Join 'enrich' can not start: input 'orders' reads Protobuf keys (shop.ShopKey) as another app wrote them, "
                        + "and input 'customers' gets its keys through the repartition topic of step 'rekey', which KSML writes.");
    }

    @Test
    void startsAStreamJoinOfRepartitionedKeysWithKeysFromAToStreamMapper() {
        final var yaml = TO_STREAM_JOIN.formatted("string", FROM_TABLE, TO_STREAM_MAPPER.formatted("key"), REPARTITION);

        assertThatCode(() -> create(yaml)).doesNotThrowAnyException();
    }

    @Test
    void stopsAStreamJoinOfSourceKeysWithWindowKeysFromAToStreamMapper() {
        assertThatThrownBy(() -> create(TO_STREAM_JOIN.formatted("string", FROM_WINDOWED_COUNT, TO_STREAM_MAPPER.formatted("key[\"key\"]"), "")))
                .hasMessageContaining("input 'clicks' gets its keys through the repartition topic of step 'rekey', which KSML writes.");
    }

    @Test
    void startsAStreamJoinOfRepartitionedKeysWithWindowKeysFromAToStreamMapper() {
        final var yaml = TO_STREAM_JOIN.formatted("string", FROM_WINDOWED_COUNT, TO_STREAM_MAPPER.formatted("key[\"key\"]"), REPARTITION);

        assertThatCode(() -> create(yaml)).doesNotThrowAnyException();
    }

    @Test
    void startsAStreamJoinOfSourceKeysWithAToStreamThatKeepsSourceKeys() {
        // Without a mapper, toStream keeps the key bytes of the other app on both sides
        assertThatCode(() -> create(TO_STREAM_JOIN.formatted("protobuf:ShopKey", FROM_TABLE, "", ""))).doesNotThrowAnyException();
    }

    @Test
    void stopsAJoinWithATableThatReadsSourceKeys() {
        assertThatThrownBy(() -> create(TABLE_JOIN))
                .hasMessageContaining("Join 'enrich' can not start: input 'customers' is a table that reads Protobuf keys (shop.ShopKey) as another app wrote them")
                .hasMessageContaining("Read 'customers' as a stream, add a repartition step, then make it a table with toTable and logging: true. "
                        + "Read 'orders' through a repartition step too.");
    }

    @Test
    void doesNotNameTheOtherInputOfATableJoinWhenItsKeysAreNotFromATopic() {
        assertThatThrownBy(() -> create(TABLE_JOIN.replace("from: orders\n    via:", "from: orders\n    via:\n      - type: repartition")))
                .hasMessageEndingWith("then make it a table with toTable and logging: true.");
    }

    @Test
    void startsAJoinWithATableMadeFromRepartitionedKeysWhenBothInputsAreRepartitioned() {
        assertThatThrownBy(() -> create(JOIN_WITH_A_TABLE_MADE_FROM_A_STREAM.formatted("")))
                .hasMessageContaining("Read 'orders' through a repartition step too, or use a key that is not Protobuf.");
        assertThatCode(() -> create(JOIN_WITH_A_TABLE_MADE_FROM_A_STREAM.formatted(REPARTITION))).doesNotThrowAnyException();
    }

    @Test
    void stopsAJoinWithAGlobalTableThatReadsSourceKeys() {
        assertThatThrownBy(() -> create(GLOBAL_TABLE_JOIN))
                .hasMessageContaining("Join 'enrich' can not start: input 'products' is a global table that reads Protobuf keys (shop.ShopKey)")
                .hasMessageContaining("Copy the topic with a KSML pipeline that changes the key to a type that is not Protobuf, for example a string, "
                        + "and read the global table from the new topic.");
    }

    @Test
    void startsAJoinWithAGlobalTableOnACopyWithAStringKey() {
        assertThatCode(() -> create(GLOBAL_TABLE_ON_A_COPY)).doesNotThrowAnyException();
    }

    @Test
    void stopsAForeignKeyJoinOfSourceKeys() {
        assertThatThrownBy(() -> create(FOREIGN_KEY_JOIN.formatted("")))
                .hasMessageContaining("Join 'enrich' can not start: input 'orders' reads Protobuf keys (shop.ShopKey) as another app wrote them, "
                        + "and the foreign key join sends these keys through its subscription topics, which KSML writes.");
    }

    @Test
    void startsAForeignKeyJoinOfATableMadeFromRepartitionedKeys() {
        assertThatCode(() -> create(FOREIGN_KEY_JOIN.formatted(REPARTITION))).doesNotThrowAnyException();
    }

    @Test
    void stopsAFunctionThatReadsTheStoreOfATableWithSourceKeys() {
        assertThatThrownBy(() -> create(FUNCTION_WITH_STORE.formatted("customers", "customers")))
                .hasMessageContaining("Function 'add_customer_name' can not start: it reads the store of table 'customers', "
                        + "which reads Protobuf keys (shop.ShopKey) as another app wrote them.");
    }

    @Test
    void startsAFunctionThatReadsItsOwnStore() {
        assertThatCode(() -> create(FUNCTION_WITH_STORE.formatted("own_store", "own_store"))).doesNotThrowAnyException();
    }

    @Test
    void stopsAJoinOfAMergeOfSourceKeysAndRepartitionedKeys() {
        assertThatThrownBy(() -> create(MERGE_JOIN.formatted("payments_by_key", "", "clicks_by_key")))
                .hasMessageContaining("Join 'enrich' can not start: one of its inputs merges keys of two writers. "
                        + "Input 'orders' reads Protobuf keys (shop.ShopKey) as another app wrote them, "
                        + "and input 'payments' gets its keys through the repartition topic of step")
                .hasMessageContaining("Add a repartition step after the merge, so that KSML writes all keys.");
    }

    @Test
    void startsAJoinOfAMergeThatTheJoinRepartitions() {
        // The key change of 'rekey' makes the join repartition the whole merged stream, so KSML writes all its keys
        final var topology = create(MERGE_JOIN.formatted("clicks_by_key", "", "payments_by_key"));

        assertThat(topology).containsSubsequence("Source: orders", "(topic: test_enrich-left-repartition)");
    }

    @Test
    void stopsAJoinOfARepartitionedMergeWithSourceKeys() {
        assertThatThrownBy(() -> create(MERGE_JOIN.formatted("clicks_by_key", "", "payments")))
                .hasMessageContaining("Join 'enrich' can not start: input 'payments' reads Protobuf keys (shop.ShopKey) as another app wrote them, "
                        + "and input 'orders' gets its keys through the repartition topic of step 'rekey', which KSML writes.");
    }

    @Test
    void startsAJoinOfAMergeWithARepartitionAfterTheMerge() {
        assertThatCode(() -> create(MERGE_JOIN.formatted("payments_by_key", REPARTITION, "clicks_by_key"))).doesNotThrowAnyException();
    }

    @Test
    void stopsAJoinAfterAPunctuateStepWithSourceKeys() {
        // The punctuate step makes the join repartition 'orders', so KSML writes its keys
        assertThatThrownBy(() -> create(PUNCTUATE_JOIN.formatted("", "payments")))
                .hasMessageContaining("input 'payments' reads Protobuf keys (shop.ShopKey) as another app wrote them, "
                        + "and input 'orders' gets its keys through the repartition topic of step 'flush', which KSML writes.");
    }

    @Test
    void stopsANamedJoinAfterAPunctuateStepWithSourceKeys() {
        assertThatThrownBy(() -> create(PUNCTUATE_JOIN.formatted(NAMED, "payments")))
                .hasMessageContaining("Join 'enrich' can not start: input 'payments' reads Protobuf keys (shop.ShopKey) as another app wrote them, "
                        + "and input 'orders' gets its keys through the repartition topic of step 'flush', which KSML writes.");
    }

    @Test
    void startsAJoinAfterAPunctuateStepWithRepartitionedKeys() {
        final var topology = create(PUNCTUATE_JOIN.formatted(NAMED, "payments_by_key"));

        assertThat(topology).containsSubsequence("Source: orders", "(topic: test_enrich-left-repartition)");
    }

    @Test
    void stopsAFunctionThatReadsTheStoreOfAnInlineJoinTableWithSourceKeys() {
        // An inline table is only a join target, so the join check stops it before the function can read its store
        assertThatThrownBy(() -> create(INLINE_TABLE_JOIN_WITH_STORE))
                .hasMessageContaining("Join 'enrich' can not start: input 'customers' is a table that reads Protobuf keys (shop.ShopKey) as another app wrote them");
    }

    @Test
    void startsJoinsOfKeysThatAreNotProtobuf() {
        assertThatCode(() -> create(TABLE_JOIN.replace("protobuf:ShopKey", "string"))).doesNotThrowAnyException();
    }

    // Returns the description of the topology
    private static String create(String yaml) {
        try (final var generator = new TopologyGenerator("app", null, PythonContextConfig.builder().build())) {
            final var definition = new TopologyDefinitionParser("test")
                    .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "test"));
            return generator.create(new StreamsBuilder(), Map.<String, TopologyDefinition>of("definition", definition)).describe().toString();
        }
    }
}
