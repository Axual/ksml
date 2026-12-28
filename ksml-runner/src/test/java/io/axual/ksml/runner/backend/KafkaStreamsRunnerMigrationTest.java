package io.axual.ksml.runner.backend;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.store.StoreUpgrade;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.errors.GroupAuthorizationException;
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

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * The migration checks of AXPD-13074 in the runner, on a cluster in memory: the state topic, the marker, and the order
 * of the startup steps.
 */
@EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
class KafkaStreamsRunnerMigrationTest {
    static final String APPLICATION_ID = "test-id";
    static final String STATE_TOPIC = APPLICATION_ID + "-ksml-state";

    // A pipeline without stores and internal topics
    static final String COPY = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: string
              copies:
                topic: copies
                keyType: string
                valueType: string
            pipelines:
              copy_clicks:
                from: clicks
                to: copies
            """;

    // A count, which has a store
    static final String COUNT = """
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
                  - type: toStream
                to: counts
            """;

    // A marker that another instance wrote
    static final String MARKER = new String(StateRecords.markerValue("2.0.0", Instant.parse("2026-12-18T10:00:00Z")), StandardCharsets.UTF_8);
    // A deadline that leaves no time for C3 to wait after its reserve, so it checks the group once
    static final Duration NO_WAIT = GroupCheck.RESERVE;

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
    @DisplayName("creates the compacted state topic on the first start of an application without stores, and writes the marker")
    void writesMarkerOnFirstStart() throws Exception {
        final var kafka = new FakeKafka();
        final var topologies = new ArrayList<Topology>();

        start(COPY, kafka, topologies);

        assertThat(topologies).as("Kafka Streams is created").hasSize(1);
        assertThat(kafka.createdTopics()).containsExactly(STATE_TOPIC);
        assertThat(kafka.values(STATE_TOPIC)).containsOnlyKeys(StateRecords.MARKER_KEY);
        assertThat(kafka.values(STATE_TOPIC).get(StateRecords.MARKER_KEY)).startsWith("{\"version\":1,");
    }

    @Test
    @DisplayName("finds the marker on a later start and doesn't write it again")
    void findsMarkerOnLaterStart() throws Exception {
        final var kafka = new FakeKafka();
        start(COPY, kafka, new ArrayList<>());

        start(COPY, kafka, new ArrayList<>());

        assertThat(kafka.producer().history()).hasSize(1);
        assertThat(kafka.createdTopics()).containsExactly(STATE_TOPIC);
    }

    @Test
    @DisplayName("writes no marker and no local marker when a check stops the start, but leaves the created state topic")
    void writesNoMarkerAfterStop() throws Exception {
        final var kafka = new FakeKafka();
        // KSML 1.x state of the count, under the name that Kafka Streams gave it
        final var store = stateDirectory.resolve(APPLICATION_ID).resolve("0_0").resolve("rocksdb").resolve("KSTREAM-AGGREGATE-STATE-STORE-0000000001");
        Files.createDirectories(store);
        Files.writeString(store.resolve("000010.sst"), "data");

        assertThatThrownBy(() -> start(COUNT, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining(StartupProblems.HEADER)
                .hasMessageContaining("Store 'KSTREAM-AGGREGATE-STATE-STORE-0000000001' has local state in task 0_0, but no step uses it.");

        assertThat(kafka.producer().history()).isEmpty();
        assertThat(kafka.createdTopics()).containsExactly(STATE_TOPIC);
        assertThat(stateDirectory.resolve(APPLICATION_ID).resolve(StoreUpgrade.MARKER_FILE)).doesNotExist();
    }

    @Test
    @DisplayName("stops when the state topic has a policy other than compact")
    void stopsOnDeletePolicy() {
        final var kafka = new FakeKafka().topic(STATE_TOPIC, 1).policy(STATE_TOPIC, "compact,delete");

        assertThatThrownBy(() -> start(COPY, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("The topic '" + STATE_TOPIC + "' has cleanup.policy=compact,delete");
        assertThat(kafka.producer().history()).isEmpty();
    }

    @Test
    @DisplayName("starts and writes the marker when it can't read the configs of the state topic, as with the resolving admin of Axual")
    void startsWhenConfigsCanNotBeRead() throws Exception {
        final var kafka = new FakeKafka().topic(STATE_TOPIC, 1).configsNotReadable();
        final var topologies = new ArrayList<Topology>();

        start(COPY, kafka, topologies);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.values(STATE_TOPIC)).containsKey(StateRecords.MARKER_KEY);
    }

    @Test
    @DisplayName("stops on a marker written by hand with a typo, and doesn't overwrite it")
    void stopsOnUnreadableMarker() {
        final var kafka = new FakeKafka().policy(STATE_TOPIC, "compact").record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, "{version: 1}");

        assertThatThrownBy(() -> start(COPY, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML can't read the record 'migration/2.0-repartition' in topic '" + STATE_TOPIC + "'");
        assertThat(kafka.producer().history()).isEmpty();
    }

    @Test
    @DisplayName("checks the length of the name of the state topic with the prefix of the topic pattern, also without internal topics")
    void checksLengthOfStateTopicName() {
        final var longId = "a".repeat(240);
        final var config = Map.of(StreamsConfig.APPLICATION_ID_CONFIG, longId);

        assertThatThrownBy(() -> start(COPY, new FakeKafka(), new ArrayList<>(), config))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining(longId + "-ksml-state (251 characters) of the state topic of KSML");
    }

    @Test
    @DisplayName("C3 stops while the consumer group has members, without writing the marker, and names the way out with the full topic name")
    void stopsWhileGroupHasMembers() {
        final var kafka = new FakeKafka().members(1);
        final var topologies = new ArrayList<Topology>();

        assertThatThrownBy(() -> start(COPY, kafka, topologies, Map.of(), NO_WAIT))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining(StartupProblems.HEADER)
                .hasMessageContaining("- The consumer group '" + APPLICATION_ID + "' still has members after ")
                .hasMessageContaining("so KSML 1.x still runs")
                .hasMessageEndingWith(StartupChecks.markerByHand(STATE_TOPIC));
        assertThat(topologies).isEmpty();
        assertThat(kafka.producer().history()).isEmpty();
    }

    @Test
    @DisplayName("C3 finds the marker that another instance wrote while the group had members, and starts without writing it again")
    void startsWhenMarkerIsWrittenWhileWaiting() throws Exception {
        final var kafka = new FakeKafka();
        kafka.members(() -> {
            kafka.record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER);
            return 1;
        });
        final var topologies = new ArrayList<Topology>();

        start(COPY, kafka, topologies, Map.of(), NO_WAIT);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.producer().history()).isEmpty();
    }

    @Test
    @DisplayName("stops without advice when another instance wrote the marker after C3 and before the stop")
    void stopsWithoutAdviceWhenMarkerIsWrittenBeforeStop() {
        // Reads of the state topic: the first read, the read in C3, and the read before the stop
        final var kafka = new FakeKafka().members(1);
        kafka.onDescribe(STATE_TOPIC, 3, () -> kafka.record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER));

        assertThatThrownBy(() -> start(COPY, kafka, new ArrayList<>(), Map.of(), NO_WAIT))
                .isInstanceOf(ExecutionException.class)
                .hasMessageEndingWith(StartupChecks.MIGRATED_DURING_CHECKS)
                .hasMessageNotContaining("consumer group");
        assertThat(kafka.producer().history()).isEmpty();
    }

    @Test
    @DisplayName("skips C3 when the marker exists, also while the group has members, as in a rolling upgrade of 2.0")
    void skipsGroupCheckWithMarker() throws Exception {
        final var kafka = new FakeKafka().policy(STATE_TOPIC, "compact").record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER).members(3);
        final var topologies = new ArrayList<Topology>();

        start(COPY, kafka, topologies, Map.of(), NO_WAIT);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.groupDescribes()).isZero();
    }

    @Test
    @DisplayName("C3 asks describeStreamsGroups for a group of group.protocol=streams")
    void checksStreamsGroup() {
        final var kafka = new FakeKafka().streamsGroup().members(1);

        assertThatThrownBy(() -> start(COPY, kafka, new ArrayList<>(), Map.of(), NO_WAIT))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("The consumer group '" + APPLICATION_ID + "' still has members");
    }

    @Test
    @DisplayName("stops with a clear message when it may not describe the consumer group")
    void stopsWhenGroupCanNotBeDescribed() {
        final var kafka = new FakeKafka().groupError(new GroupAuthorizationException("Not authorized to access group: " + APPLICATION_ID));

        assertThatThrownBy(() -> start(COPY, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML could not describe the consumer group '" + APPLICATION_ID + "'")
                .hasMessageContaining("Not authorized");
    }

    void start(String yaml, FakeKafka kafka, List<Topology> topologies) throws Exception {
        start(yaml, kafka, topologies, Map.of());
    }

    void start(String yaml, FakeKafka kafka, List<Topology> topologies, Map<String, String> kafkaConfig) throws Exception {
        start(yaml, kafka, topologies, kafkaConfig, Duration.ofSeconds(30));
    }

    void start(String yaml, FakeKafka kafka, List<Topology> topologies, Map<String, String> kafkaConfig, Duration deadline) throws Exception {
        final var definition = new TopologyDefinitionParser("test")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "test"));
        final var configs = new HashMap<String, String>();
        configs.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        configs.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092");
        configs.putAll(kafkaConfig);
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.<String, TopologyDefinition>of("definition", definition))
                .kafkaConfig(configs)
                .storageDirectory(stateDirectory.toString())
                .build();
        new KafkaStreamsRunner(config, (topology, _) -> {
            topologies.add(topology);
            return mock(KafkaStreams.class);
        }, kafka.setup(deadline));
    }
}
