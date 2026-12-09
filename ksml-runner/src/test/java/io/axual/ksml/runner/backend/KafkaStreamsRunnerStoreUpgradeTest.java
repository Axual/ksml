package io.axual.ksml.runner.backend;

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

import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.exception.ExecutionException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.store.StoreUpgrade;
import io.axual.ksml.type.UserType;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.graalvm.home.Version;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The runner checks the KSML 1.x local state with the stores of the topology that it built, before Kafka Streams
 * starts (AXPD-12452). {@code StoreUpgradeTest} tests the check with lists made by hand; these tests check that the
 * runner passes the lists of {@code TopologyGenerator} to it.
 */
@EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
class KafkaStreamsRunnerStoreUpgradeTest {
    private static final String APPLICATION_ID = "test-id";
    // The store that Kafka Streams gave the count in KSML 1.x
    private static final String KSML1_STORE = "KSTREAM-AGGREGATE-STATE-STORE-0000000001";

    // The count, with the given store lines
    private static final String COUNT = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: string
              counts:
                topic: counts
                keyType: string
                valueType: long
            pipelines:
              count_clicks:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
            %s
                  - type: toStream
                to: counts
            """;

    // A foreign-key join at step2, with the given name line
    private static final String FOREIGN_KEY_JOIN = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: string
              out:
                topic: out
                keyType: string
                valueType: string
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: string
            pipelines:
              enrich_orders:
                from: orders
                via:
                  - type: toTable
                  - type: join
            %s
                    table: customers
                    foreignKeyExtractor:
                      resultType: string
                      expression: value
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                  - type: toStream
                to: out
            """;

    // A Python step with a store between a key change and a count. With topology optimization 'all' it runs behind the
    // repartition topic of the count, where KSML 1.x ran it before that topic. The store sets 'logging' as KSML 1.x had
    // it, so that only the check of moved stores can stop the start
    private static final String SELECT_KEY_LAST_ORDER_COUNT = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: json
              counts:
                topic: counts
                keyType: string
                valueType: long
            stores:
              last_order:
                type: keyValue
                keyType: string
                valueType: json
                logging: false
            pipelines:
              count_users:
                from: orders
                via:
                  - type: selectKey
                    name: rekey
                    mapper:
                      resultType: string
                      expression: value["user"]
                  - type: transformValue
                    name: remember
                    mapper:
                      resultType: json
                      code: |
                        last_order.put(key, value)
                      expression: value
                      stores:
                        - last_order
                  - type: groupByKey
                    name: group
                  - type: count
                    name: count
                  - type: toStream
                to: counts
            """;

    @TempDir
    Path stateDirectory;

    static boolean isRunningOnGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeAll
    static void registerNotations() {
        final var jsonNotation = new JsonNotation();
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
    }

    @Test
    @DisplayName("stops the start when a store that Kafka Streams named in 1.x has local state that no step uses")
    void stopsForUnusedKsml1Store() throws Exception {
        final var store = createKeyValueStore(KSML1_STORE);
        final var topologies = new ArrayList<Topology>();

        assertThatThrownBy(() -> start(COUNT.formatted(""), topologies))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store '" + KSML1_STORE + "' has local state in task 0_0, but no step uses it.");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();
        assertThat(store).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("starts when a step pins the store to the name that Kafka Streams gave it in 1.x, and keeps its state")
    void startsForStorePinnedToKsml1Name() throws Exception {
        final var store = createKeyValueStore(KSML1_STORE);

        final var topologies = new ArrayList<Topology>();

        start(COUNT.formatted("""
                        store:
                          name: %s
                          type: keyValue
                """.formatted(KSML1_STORE).stripTrailing()), topologies);

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
        assertThat(store).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops the start when a store declared without a name has local state under the name KSML 1.x gave it")
    void stopsForStateUnderKsml1NameOfStoreDeclaredWithoutName() throws Exception {
        final var store = createKeyValueStore("step2");
        final var topologies = new ArrayList<Topology>();

        assertThatThrownBy(() -> start(COUNT.formatted("""
                        store:
                          type: keyValue
                """.stripTrailing()), topologies))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'test_count_clicks_count' is declared without a name. KSML 1.x named it 'step2', which has local state in task 0_0");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();
        assertThat(store).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("stops the start when the subscription store that KSML 1.x named after the step of a foreign-key join has local state that no step uses")
    void stopsForUnusedKsml1SubscriptionStore() throws Exception {
        final var store = createKeyValueStore("test_step2-subscription-store");
        final var topologies = new ArrayList<Topology>();

        assertThatThrownBy(() -> start(FOREIGN_KEY_JOIN.formatted(""), topologies))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'test_step2-subscription-store' has local state in task 0_0, but no step uses it.")
                .hasMessageContaining("Set 'name: step2' on the join to keep the data");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();
        assertThat(store).exists();
    }

    @Test
    @DisplayName("starts when the foreign-key join has the name: that keeps the subscription store of 1.x")
    void startsForForeignKeyJoinWithKsml1Name() throws Exception {
        final var store = createKeyValueStore("test_step2-subscription-store");
        final var topologies = new ArrayList<Topology>();

        start(FOREIGN_KEY_JOIN.formatted("        name: step2"), topologies);

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
        assertThat(store).exists();
    }

    @Test
    @DisplayName("stops the start on an empty state directory when the changelog topic of a store that Kafka Streams named in 1.x is left that no step uses")
    void stopsForUnusedKsml1Changelog() {
        final var topologies = new ArrayList<Topology>();
        final var changelog = APPLICATION_ID + "-" + KSML1_STORE + "-changelog";

        assertThatThrownBy(() -> start(COUNT.formatted(""), topologies, false, TestAdmins.withTopics(List.of(changelog, "clicks", "counts"))))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store '" + KSML1_STORE + "' has the changelog topic '" + changelog + "', but no step uses it.")
                .hasMessageContaining("set 'allowUnusedKsml1State: true' in the 'ksml' section of the runner configuration to start it empty.");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("with a topic pattern, removes the prefix from the topics before the check, so it finds the 1.x changelog topic among other topics")
    void stopsForUnusedKsml1ChangelogWithTopicPattern() {
        final var topologies = new ArrayList<Topology>();
        final var changelog = APPLICATION_ID + "-" + KSML1_STORE + "-changelog";
        final var patternConfig = Map.of("axual.topic.pattern", "{tenant}-{topic}", "tenant", "acme");
        // With a topic outside the pattern and a topic of another tenant, which the listing leaves out
        final var topics = List.of("acme-" + changelog, "offsets", "other-" + changelog);

        assertThatThrownBy(() -> start(COUNT.formatted(""), topologies, patternConfig, TestAdmins.withPatternTopics(topics)))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store '" + KSML1_STORE + "' has the changelog topic '" + changelog + "', but no step uses it.")
                .hasMessageNotContaining("Could not list");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("starts on an empty state directory when a step pins the store to the name of the 1.x changelog topic")
    void startsForChangelogOfStorePinnedToKsml1Name() throws Exception {
        final var topologies = new ArrayList<Topology>();

        start(COUNT.formatted("""
                        store:
                          name: %s
                          type: keyValue
                """.formatted(KSML1_STORE).stripTrailing()), topologies, false, TestAdmins.withTopics(List.of(APPLICATION_ID + "-" + KSML1_STORE + "-changelog")));

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("with allowUnusedKsml1State, starts without the unused 1.x state, also when the changelog topic is left")
    void allowUnusedKsml1StateStartsWithoutUnusedState() throws Exception {
        final var store = createKeyValueStore(KSML1_STORE);
        final var topologies = new ArrayList<Topology>();

        start(COUNT.formatted(""), topologies, true, TestAdmins.withTopics(List.of(APPLICATION_ID + "-" + KSML1_STORE + "-changelog")));

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
        assertThat(store).exists();
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("stops the first start when it can't list the topics, and starts when the state directory is marked")
    void stopsFirstStartWhenTopicsCantBeListed() throws Exception {
        final var topologies = new ArrayList<Topology>();
        final Function<StreamsConfig, Admin> failingAdmin = _ -> {
            throw new KafkaException("Failed to create new KafkaAdminClient");
        };

        assertThatThrownBy(() -> start(COUNT.formatted(""), topologies, false, failingAdmin))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Could not list the topics to check for the changelog topics of KSML 1.x stores that no step uses.")
                .hasMessageContaining("set 'allowUnusedKsml1State: true'");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();

        Files.createDirectories(marker().getParent());
        Files.writeString(marker(), "checked");
        start(COUNT.formatted(""), topologies, false, failingAdmin);

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
    }

    @Test
    @DisplayName("stops the start when a store that topology optimization moved behind a repartition topic has 1.x local state")
    void stopsForLocalStateOfMovedStore() throws Exception {
        final var store = createKeyValueStore("last_order");
        final var topologies = new ArrayList<Topology>();

        assertThatThrownBy(() -> start(SELECT_KEY_LAST_ORDER_COUNT, topologies))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Store 'last_order' has local state in task 0_0, from before its step moved.")
                .hasMessageContaining("its step 'test_remember' now runs behind the repartition topic 'test_group-repartition'");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();
        assertThat(store).exists();
        assertThat(marker()).doesNotExist();
    }

    @Test
    @DisplayName("starts when a store that topology optimization moved has no local state")
    void startsForMovedStoreWithoutLocalState() throws Exception {
        final var topologies = new ArrayList<Topology>();

        start(SELECT_KEY_LAST_ORDER_COUNT, topologies);

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
        assertThat(marker()).exists();
    }

    @Test
    @DisplayName("starts with the 1.x local state of the store when topology optimization is off, because then its step did not move")
    void startsForLocalStateOfStoreWithoutOptimization() throws Exception {
        final var store = createKeyValueStore("last_order");
        final var topologies = new ArrayList<Topology>();

        start(SELECT_KEY_LAST_ORDER_COUNT, topologies, Map.of(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.NO_OPTIMIZATION), TestAdmins.withoutTopics());

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
        assertThat(store).exists();
        assertThat(marker()).exists();
    }

    // Creates a runner for the definition in a cluster without topics, and collects the topologies that Kafka Streams gets
    private void start(String yaml, List<Topology> topologies) throws Exception {
        start(yaml, topologies, false, TestAdmins.withoutTopics());
    }

    private void start(String yaml, List<Topology> topologies, boolean allowUnusedKsml1State, Function<StreamsConfig, Admin> adminFactory) throws Exception {
        start(yaml, topologies, allowUnusedKsml1State, Map.of(), adminFactory);
    }

    // As above, with more Kafka settings, such as a topic pattern
    private void start(String yaml, List<Topology> topologies, Map<String, String> kafkaConfig, Function<StreamsConfig, Admin> adminFactory) throws Exception {
        start(yaml, topologies, false, kafkaConfig, adminFactory);
    }

    private void start(String yaml, List<Topology> topologies, boolean allowUnusedKsml1State, Map<String, String> kafkaConfig, Function<StreamsConfig, Admin> adminFactory) throws Exception {
        final var definition = new TopologyDefinitionParser("test")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "test"));
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.<String, TopologyDefinition>of("definition", definition))
                .kafkaConfig(kafkaConfigWith(kafkaConfig))
                .storageDirectory(stateDirectory.toString())
                .allowUnusedKsml1State(allowUnusedKsml1State)
                .build();
        new KafkaStreamsRunner(config, (topology, _) -> {
            topologies.add(topology);
            return mock(KafkaStreams.class);
        }, adminFactory);
    }

    private static Map<String, String> kafkaConfigWith(Map<String, String> kafkaConfig) {
        final var result = new HashMap<String, String>();
        result.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        result.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092");
        result.putAll(kafkaConfig);
        return result;
    }

    // KSML 1.x local state of a key-value store in task 0_0, as RocksDB leaves it with data
    private Path createKeyValueStore(String store) throws IOException {
        final var storeDirectory = stateDirectory.resolve(APPLICATION_ID).resolve("0_0").resolve("rocksdb").resolve(store);
        Files.createDirectories(storeDirectory);
        Files.writeString(storeDirectory.resolve("000010.sst"), "data");
        return storeDirectory;
    }

    private Path marker() {
        return stateDirectory.resolve(APPLICATION_ID).resolve(StoreUpgrade.MARKER_FILE);
    }
}
