package io.axual.ksml;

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
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.TopologyGenerator.GeneratedTableStore;
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.InternalTopics;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.store.StoreUpgrade.SharedJoinStore;
import io.axual.ksml.testutil.TestStreamsBuilder;
import io.axual.ksml.type.UserType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** The stores that TopologyGenerator gives to the KSML 1.x upgrade check (AXPD-12445). */
class TopologyGeneratorUpgradeStoresTest {

    @BeforeAll
    static void registerNotations() {
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    @ParameterizedTest(name = "topology.optimization: {0}")
    @NullSource
    @ValueSource(strings = {"none"})
    @DisplayName("without reuse of table input topics, the upgrade check gets the declared stores, also of a table, but not the window stores of stream-stream joins or a global table")
    void upgradeCheckedStores(String optimization) throws Exception {
        try (final var generator = new TopologyGenerator("upgrade_stores.app", optimization, null)) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition()));

            assertThat(generator.upgradeCheckedStores()).extracting(StateStoreDefinition::name)
                    .containsExactlyInAnyOrder("python_store", "count_store", "table_input");
            assertThat(generator.userStateStores()).extracting(StateStoreDefinition::name).containsExactly("python_store");
            // The count store is a copy made by the operation, which keeps the values as declared
            assertThat(generator.upgradeCheckedStores()).allSatisfy(store -> {
                assertThat(store.declaredLogging()).isNull();
                assertThat(store.declaredTimestamped()).isNull();
            });
        }
    }

    @ParameterizedTest(name = "topology.optimization: {0}")
    @ValueSource(strings = {"all", "reuse.ktable.source.topics"})
    @DisplayName("when Kafka Streams reuses table input topics as changelogs, the upgrade check leaves out the table store")
    void upgradeCheckedStoresWithTableSourceTopicReuse(String optimization) throws Exception {
        try (final var generator = new TopologyGenerator("upgrade_stores.app", optimization, null)) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition()));

            assertThat(generator.upgradeCheckedStores()).extracting(StateStoreDefinition::name)
                    .containsExactlyInAnyOrder("python_store", "count_store");
        }
    }

    @Test
    @DisplayName("the upgrade check gets the shared stores of left and outer joins, with the names that Kafka Streams gives them")
    void sharedJoinStores() throws Exception {
        try (final var generator = new TopologyGenerator("upgrade_stores.app")) {
            final var topology = generator.create(TestStreamsBuilder.create(), Map.of("definition", definition()));

            assertThat(generator.sharedJoinStores())
                    .extracting(SharedJoinStore::name, store -> store.thisStore().name(), store -> store.otherStore().name())
                    .containsExactlyInAnyOrder(
                            tuple("this_store-outer-shared-join-store", "this_store", "other_store"),
                            tuple("left_this_store-left-shared-join-store", "left_this_store", "left_other_store"));
            // The topology has stores with these names, so a rename in Kafka Streams fails this test
            final var description = topology.describe().toString();
            assertThat(generator.sharedJoinStores()).allSatisfy(store -> assertThat(description).contains(store.name()));
        }
    }

    @ParameterizedTest(name = "topology.optimization: {0}")
    @NullSource
    @ValueSource(strings = {"none"})
    @DisplayName("without reuse of table input topics, the generator lists the stores that Kafka Streams made for a joined or grouped table without a store")
    void generatedTableStores(String optimization) throws Exception {
        try (final var generator = new TopologyGenerator("generated_table_stores.app", optimization, null)) {
            final var topology = generator.create(TestStreamsBuilder.create(), Map.of("definition", definition("pipelines/test-generated-table-stores.yaml")));

            assertThat(generator.generatedTableStores()).extracting(GeneratedTableStore::topic)
                    .containsExactlyInAnyOrder("customers", "regions");
            assertThat(generator.generatedTableStores()).allSatisfy(store ->
                    assertThat(store.store()).matches(store.topic() + "-STATE-STORE-\\d{10}"));
            // The topology has stores with these names, so a naming change in Kafka Streams fails this test
            final var description = topology.describe().toString();
            assertThat(generator.generatedTableStores()).allSatisfy(store -> assertThat(description).contains(store.store()));
        }
    }

    @ParameterizedTest(name = "topology.optimization: {0}")
    @ValueSource(strings = {"all", "reuse.ktable.source.topics"})
    @DisplayName("when Kafka Streams reuses table input topics as changelogs, the generator lists no generated table stores")
    void generatedTableStoresWithTableSourceTopicReuse(String optimization) throws Exception {
        try (final var generator = new TopologyGenerator("generated_table_stores.app", optimization, null)) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition("pipelines/test-generated-table-stores.yaml")));

            assertThat(generator.generatedTableStores()).isEmpty();
        }
    }

    @Test
    @DisplayName("stores with a generated name are new in 2.0, so the upgrade check leaves them out, but a store pinned to its 1.x name, and a store declared without a name, with the name 1.x gave it, stay in (AXPD-12452)")
    void generatedStoresAreNotUpgradeChecked() throws Exception {
        final var yaml = """
                streams:
                  clicks:
                    topic: clicks
                    keyType: string
                    valueType: string
                  pages:
                    topic: pages
                    keyType: string
                    valueType: string
                  views:
                    topic: views
                    keyType: string
                    valueType: string
                pipelines:
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                      - type: toStream
                    forEach:
                      code: log.info("key={}", key)
                  count_pages:
                    from: pages
                    via:
                      - type: groupByKey
                      - type: count
                        store:
                          type: keyValue
                          persistent: true
                      - type: toStream
                    forEach:
                      code: log.info("key={}", key)
                  count_views:
                    from: views
                    via:
                      - type: groupByKey
                      - type: count
                        store:
                          name: KSTREAM-AGGREGATE-STATE-STORE-0000000001
                          type: keyValue
                      - type: toStream
                    forEach:
                      code: log.info("key={}", key)
                """;
        final var definition = new TopologyDefinitionParser("test")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "upgrade_stores"));
        try (final var generator = new TopologyGenerator("upgrade_stores.app")) {
            final var topology = generator.create(TestStreamsBuilder.create(), Map.of("definition", definition));

            // The topology has the generated stores, so the names below are the ones the check would have seen
            assertThat(topology.describe().toString()).contains("test_count_clicks_count", "test_count_pages_count");
            assertThat(generator.upgradeCheckedStores()).extracting(StateStoreDefinition::name, StateStoreDefinition::ksml1Name)
                    .containsExactlyInAnyOrder(
                            tuple("test_count_pages_count", "step2"),
                            tuple("KSTREAM-AGGREGATE-STATE-STORE-0000000001", null));
            assertThat(generator.userStateStores()).isEmpty();
        }
    }

    @Test
    @DisplayName("the upgrade check gets the names of all stores of the topology, also generated stores and the stores that Kafka Streams creates (AXPD-12452)")
    void storeNames() throws Exception {
        try (final var generator = new TopologyGenerator("upgrade_stores.app")) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition()));

            assertThat(generator.storeNames())
                    .contains("python_store", "count_store", "this_store", "other_store", "this_store-outer-shared-join-store")
                    .containsAll(generator.upgradeCheckedStores().stream().map(StateStoreDefinition::name).toList());
        }
    }

    @Test
    @DisplayName("the upgrade check gets every internal topic that the topology can create, and the namespaces of the definitions (AXPD-12452)")
    void upgradeTopologyNames() throws Exception {
        try (final var generator = new TopologyGenerator("upgrade_stores.app")) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition("pipelines/test-upgrade-topology-names.yaml")));
            final var names = generator.upgradeTopologyNames();

            assertThat(names.stores()).isEqualTo(generator.storeNames());
            assertThat(names.internalTopics())
                    .containsAll(generator.internalTopics().stream().map(InternalTopics.Topic::name).toList())
                    .containsAll(generator.storeNames().stream().map(store -> "upgrade_stores.app-" + store + "-changelog").toList())
                    .anyMatch(topic -> topic.endsWith("-repartition"))
                    .anyMatch(topic -> topic.endsWith("-subscription-registration-topic"))
                    .anyMatch(topic -> topic.endsWith("-subscription-response-topic"))
                    .allMatch(topic -> topic.startsWith("upgrade_stores.app-"));
            assertThat(names.namespaces()).containsExactly("test");
        }
    }

    private static TopologyDefinition definition() throws Exception {
        return definition("pipelines/test-upgrade-checked-stores.yaml");
    }

    private static TopologyDefinition definition(String resource) throws Exception {
        final var path = Paths.get(ClassLoader.getSystemResource(resource).toURI());
        final var yaml = YAMLObjectMapper.INSTANCE.readValue(Files.readString(path), JsonNode.class);
        return new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(yaml, "upgrade_stores"));
    }
}
