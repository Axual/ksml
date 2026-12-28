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

import io.axual.ksml.client.resolving.ResolvingClientConfig;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.type.UserType;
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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * With an Axual topic pattern, the runner checks before Kafka Streams starts that every internal topic name, with the
 * prefix, fits in 249 characters (AXPD-12452). The Python functions of the definitions need GraalVM.
 */
@EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
class KafkaStreamsRunnerTopicNameLengthTest {
    private static final String PIPELINE = "p".repeat(60);
    // test-id-test_<pipeline>_join-subscription-registration-topic has 110 characters, so a prefix of 150 is too long
    private static final String LONG_PREFIX = "x".repeat(150);

    private static final String STREAMS = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: string
              out:
                topic: out
                keyType: string
                valueType: string
              counts:
                topic: counts
                keyType: string
                valueType: long
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: string
            pipelines:
            """;

    private static final String FOREIGN_KEY_JOIN = STREAMS + """
              %s:
                from: orders
                via:
                  - type: toTable
                  - type: join
                    table: customers
                    foreignKeyExtractor:
                      resultType: string
                      expression: value
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                  - type: toStream
                to: out
            """.formatted(PIPELINE);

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
    @DisplayName("a foreign-key join topic that is too long with the prefix stops the start, naming the pipeline, step and topic")
    void tooLongTopicStopsTheStart() {
        final var topologies = new ArrayList<Topology>();
        assertThatThrownBy(() -> start(FOREIGN_KEY_JOIN, LONG_PREFIX, topologies))
                .hasMessageContaining("pipeline \"" + PIPELINE + "\", step2 (join)")
                .hasMessageContaining(LONG_PREFIX + "-test-id-test_" + PIPELINE + "_join-subscription-registration-topic")
                .hasMessageContaining("249");
        assertThat(topologies).as("Kafka Streams is not created").isEmpty();
    }

    @Test
    @DisplayName("names that fit with the prefix start, and are not shortened")
    void namesThatFitStartUnchanged() throws Exception {
        final var topologies = new ArrayList<Topology>();
        start(FOREIGN_KEY_JOIN, "x", topologies);
        assertThat(topologies).singleElement()
                .satisfies(topology -> assertThat(topology.describe().toString())
                        .contains("test_" + PIPELINE + "_join-subscription-registration-topic"));
    }

    @Test
    @DisplayName("the serdes get the resolved internal topic names, with the names a foreign key join serializes with, and no source topic")
    void fillsTheInternalTopicNames() throws Exception {
        start(FOREIGN_KEY_JOIN, "x", new ArrayList<>());
        final var registration = "x-test-id-test_" + PIPELINE + "_join-subscription-registration-topic";
        assertThat(ExecutionContext.INSTANCE.internalTopicNames().names())
                .contains(registration, registration + "-pk", registration + "-fk", registration + "-vh",
                        "x-test-id-test_" + PIPELINE + "_join-subscription-response-topic")
                .anyMatch(name -> name.startsWith("x-test-id-") && name.endsWith("-changelog"))
                .doesNotContain("x-orders", "x-customers", "x-out", "orders", "customers", "out")
                .allMatch(name -> name.startsWith("x-test-id-"));
    }

    @Test
    @DisplayName("a step with a long name: is checked too")
    void namedStepIsChecked() {
        final var name = "c".repeat(80);
        final var definition = STREAMS + """
                  count_orders:
                    from: orders
                    via:
                      - type: groupByKey
                      - type: count
                        name: %s
                      - type: toStream
                    to: counts
                """.formatted(name);
        assertThatThrownBy(() -> start(definition, LONG_PREFIX, new ArrayList<>()))
                .hasMessageContaining("pipeline \"count_orders\", step2 (count)")
                .hasMessageContaining(LONG_PREFIX + "-test-id-test_" + name + "-changelog");
    }

    @Test
    @DisplayName("a store declared with a long name is checked too")
    void declaredStoreIsChecked() {
        final var store = "s".repeat(90);
        final var definition = STREAMS + """
                  count_orders:
                    from: orders
                    via:
                      - type: groupByKey
                      - type: count
                        store:
                          name: %s
                          type: keyValue
                      - type: toStream
                    to: counts
                """.formatted(store);
        assertThatThrownBy(() -> start(definition, LONG_PREFIX, new ArrayList<>()))
                .hasMessageContaining("pipeline \"count_orders\", step2 (count)")
                .hasMessageContaining(LONG_PREFIX + "-test-id-" + store + "-changelog");
    }

    @Test
    @DisplayName("tables and global tables with a long topic start: their stores have no changelog topic")
    void tableStoresWithoutChangelogStart() throws Exception {
        // <prefix>-<topic> has 241 characters and fits, <prefix>-test-id-<topic>-changelog would have 259
        final var tableTopic = "t".repeat(90);
        final var globalTableTopic = "g".repeat(90);
        final var definition = """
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
                    topic: %s
                    keyType: string
                    valueType: string
                globalTables:
                  products:
                    topic: %s
                    keyType: string
                    valueType: string
                pipelines:
                  enrich_orders:
                    from: orders
                    via:
                      - type: join
                        table: customers
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                      - type: join
                        globalTable: products
                        mapper:
                          resultType: string
                          expression: value
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                    to: out
                """.formatted(tableTopic, globalTableTopic);
        final var topologies = new ArrayList<Topology>();
        start(definition, LONG_PREFIX, topologies);
        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
    }

    // Creates a runner with the topic pattern {tenant}-{topic}, and collects the topologies that Kafka Streams gets
    private void start(String yaml, String tenant, List<Topology> topologies) throws Exception {
        final var definition = new TopologyDefinitionParser("test")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "test"));
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.<String, TopologyDefinition>of("definition", definition))
                .kafkaConfig(Map.of(
                        StreamsConfig.APPLICATION_ID_CONFIG, "test-id",
                        StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092",
                        "tenant", tenant,
                        ResolvingClientConfig.TOPIC_PATTERN_CONFIG, "{tenant}-{topic}"))
                .storageDirectory(stateDirectory.toString())
                .build();
        new KafkaStreamsRunner(config, (topology, _) -> {
            topologies.add(topology);
            return mock(KafkaStreams.class);
        }, TestAdmins.setup(TestAdmins.withoutTopics()));
    }
}
