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
import org.apache.kafka.clients.consumer.ConsumerConfig;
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
import java.util.concurrent.atomic.AtomicInteger;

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

    // A count by value, with a repartition topic that KSML names after the operation, which KSML 1.x never did
    static final String GROUP_BY = """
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
              count_by_value:
                from: clicks
                via:
                  - type: groupBy
                    mapper:
                      resultType: string
                      expression: value
                  - type: count
                  - type: toStream
                to: counts
            """;
    // Its repartition topic, which only KSML 2.0 names
    static final String GENERATED_TOPIC = APPLICATION_ID + "-test_count_by_value_groupBy-repartition";
    // A repartition topic that KSML 1.x named after the step position, and that no step of 2.0 reads
    static final String UNUSED_TOPIC = APPLICATION_ID + "-test_count_by_value_step1-repartition";

    // Guide case 1: a key operation, a filter and a step with store s1 before groupByKey. KSML 1.x ran the filter and
    // the store step in front of the repartition topic; 2.0 runs them behind it
    static final String MOVED = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: string
              counts:
                topic: counts
                keyType: string
                valueType: long
            stores:
              s1:
                type: keyValue
                keyType: string
                valueType: string
            pipelines:
              p:
                from: clicks
                via:
                  - type: transformKey
                    name: k
                    mapper:
                      resultType: string
                      expression: value
                  - type: filter
                    name: f
                    if:
                      expression: True
                  - type: transformValue
                    name: remember
                    mapper:
                      resultType: string
                      expression: value
                      stores:
                        - s1
                  - type: groupByKey
                    name: p_group
                  - type: count
                    name: p_count
                  - type: toStream
                    name: p_to_stream
                to: counts
            """;
    static final String MOVED_CHANGELOG = APPLICATION_ID + "-s1-changelog";
    // The repartition topic that the moved steps now run behind
    static final String MOVED_TOPIC = APPLICATION_ID + "-test_p_group-repartition";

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

    @Test
    @DisplayName("C2 stops for records that KSML 1.x left in a topic that no step reads, also with the marker when the group is empty")
    void stopsForLagInUnusedTopic() {
        final var kafka = new FakeKafka().policy(STATE_TOPIC, "compact").record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER)
                .record(UNUSED_TOPIC, 0, "k", "a").record(UNUSED_TOPIC, 0, "k", "b")
                .committed(UNUSED_TOPIC, 0, 1);
        final var topologies = new ArrayList<Topology>();

        assertThatThrownBy(() -> start(GROUP_BY, kafka, topologies))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("- Repartition topic '" + UNUSED_TOPIC + "' has a lag of 1 (partition 0), and no step reads it anymore.")
                .hasMessageNotContaining(StartupChecks.markerByHand(STATE_TOPIC));
        assertThat(topologies).isEmpty();
    }

    @Test
    @DisplayName("C2 only warns for lag in a topic that no step reads when the marker exists and another instance is in the group, as in a rolling upgrade of 2.x")
    void warnsForLagInUnusedTopicDuringRollingUpgrade() throws Exception {
        // The members have the group.instance.id ksml-0 and ksml-1; this instance is ksml-0
        final var kafka = markedWithLagInUnusedTopic().members(2);
        final var topologies = new ArrayList<Topology>();

        start(GROUP_BY, kafka, topologies, Map.of(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "ksml-0"));

        assertThat(topologies).hasSize(1);
        assertThat(kafka.groupDescribes()).isEqualTo(1);
    }

    @Test
    @DisplayName("C2 stops for lag in a topic that no step reads when the only member of the group is the old member of this instance")
    void stopsForLagInUnusedTopicWithOnlyOwnMember() {
        final var kafka = markedWithLagInUnusedTopic().members(1);

        assertThatThrownBy(() -> start(GROUP_BY, kafka, new ArrayList<>(), Map.of(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "ksml-0")))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("- Repartition topic '" + UNUSED_TOPIC + "' has a lag of 1 (partition 0), and no step reads it anymore.");
    }

    @Test
    @DisplayName("without group.instance.id, C2 only warns for lag in a topic that no step reads, without a wait, when the group has more members than this instance has threads")
    void warnsForLagInUnusedTopicWithMoreMembersThanThreads() throws Exception {
        final var kafka = markedWithLagInUnusedTopic().members(2);
        final var topologies = new ArrayList<Topology>();

        start(GROUP_BY, kafka, topologies);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.groupDescribes()).isEqualTo(1);
    }

    @Test
    @DisplayName("without group.instance.id, C2 only warns for lag in a topic that no step reads when the old members of this instance stay during the wait")
    void warnsForLagInUnusedTopicWhenMembersStay() throws Exception {
        final var kafka = markedWithLagInUnusedTopic().members(2);
        final var topologies = new ArrayList<Topology>();

        // Less time than the reserve of the lag read is left, so KSML doesn't wait
        start(GROUP_BY, kafka, topologies, Map.of(StreamsConfig.NUM_STREAM_THREADS_CONFIG, "2"), NO_WAIT);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.groupDescribes()).isEqualTo(2);
    }

    @Test
    @DisplayName("without group.instance.id, C2 waits until the stopped instance leaves the group, and then stops for lag in a topic that no step reads")
    void stopsForLagInUnusedTopicWhenMemberLeaves() {
        final var describes = new AtomicInteger();
        final var kafka = markedWithLagInUnusedTopic().members(() -> describes.incrementAndGet() == 1 ? 1 : 0);

        assertThatThrownBy(() -> start(GROUP_BY, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("- Repartition topic '" + UNUSED_TOPIC + "' has a lag of 1 (partition 0), and no step reads it anymore.");
        assertThat(describes).hasValue(2);
    }

    private static FakeKafka markedWithLagInUnusedTopic() {
        return new FakeKafka().policy(STATE_TOPIC, "compact").record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER)
                .record(UNUSED_TOPIC, 0, "k", "a").record(UNUSED_TOPIC, 0, "k", "b")
                .committed(UNUSED_TOPIC, 0, 1);
    }

    @Test
    @DisplayName("C2 checks the lag of a topic that no step reads when the marker exists and KSML can't describe the group")
    void checksUnusedTopicWhenGroupCanNotBeDescribed() {
        final var kafka = new FakeKafka().policy(STATE_TOPIC, "compact").record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER)
                .groupError(new GroupAuthorizationException("Not authorized to access group: " + APPLICATION_ID))
                .record(UNUSED_TOPIC, 0, "k", "a").record(UNUSED_TOPIC, 0, "k", "b")
                .committed(UNUSED_TOPIC, 0, 1);

        assertThatThrownBy(() -> start(GROUP_BY, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("- Repartition topic '" + UNUSED_TOPIC + "' has a lag of 1 (partition 0), and no step reads it anymore.");
    }

    @Test
    @DisplayName("C2 passes for a topic that no step reads when KSML 1.x read all its records, and writes the marker")
    void passesForUnusedTopicWithoutLag() throws Exception {
        final var kafka = new FakeKafka().record(UNUSED_TOPIC, 0, "k", "a").committed(UNUSED_TOPIC, 0, 1);
        final var topologies = new ArrayList<Topology>();

        start(GROUP_BY, kafka, topologies);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.values(STATE_TOPIC)).containsKey(StateRecords.MARKER_KEY);
    }

    @Test
    @DisplayName("C2 stops when the group has no committed offsets at all and a topic that no step reads has records")
    void stopsWithoutAnyOffsets() {
        final var kafka = new FakeKafka().record(UNUSED_TOPIC, 0, "k", "a");

        assertThatThrownBy(() -> start(GROUP_BY, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("has no committed offsets at all");
    }

    @Test
    @DisplayName("when C3 stops, C2 doesn't read the topics but names the topics to drain before KSML 1.x stops")
    void namesTopicsToDrainWhenGroupHasMembers() {
        final var kafka = new FakeKafka().members(1).record(UNUSED_TOPIC, 0, "k", "a").committed(UNUSED_TOPIC, 0, 0);

        assertThatThrownBy(() -> start(GROUP_BY, kafka, new ArrayList<>(), Map.of(), NO_WAIT))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("still has members")
                .hasMessageContaining("- Before you stop KSML 1.x, stop the producers and wait until these topics have no lag: '" + UNUSED_TOPIC + "'.")
                .hasMessageNotContaining("has a lag of");
    }

    @Test
    @DisplayName("takes committed offsets on a topic that only KSML 2.0 names as a 2.0 run, skips C3 and writes the marker again")
    void writesMarkerAgainAfter2Run() throws Exception {
        final var kafka = new FakeKafka().members(2).committed(GENERATED_TOPIC, 0, 7);
        final var topologies = new ArrayList<Topology>();

        start(GROUP_BY, kafka, topologies, Map.of(), NO_WAIT);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.groupDescribes()).isZero();
        assertThat(kafka.values(STATE_TOPIC)).containsKey(StateRecords.MARKER_KEY);
    }

    @Test
    @DisplayName("doesn't take a 1.x group with offsets on all its topics for a 2.0 run")
    void doesNotTake1xGroupFor2Run() {
        final var kafka = new FakeKafka().members(1).committed(UNUSED_TOPIC, 0, 3).committed("clicks", 0, 3);

        assertThatThrownBy(() -> start(GROUP_BY, kafka, new ArrayList<>(), Map.of(), NO_WAIT))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("still has members");
    }

    @Test
    @DisplayName("C1 stops for records with a value in the changelog of a store whose step moved, and names the step and the topic")
    void stopsForChangelogOfMovedStore() {
        final var kafka = new FakeKafka().record(MOVED_CHANGELOG, 0, "k", null).record(MOVED_CHANGELOG, 0, "k", "v");

        assertThatThrownBy(() -> start(MOVED, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("- Store 's1' has records in the changelog topic '" + MOVED_CHANGELOG + "', written by KSML 1.x before its step moved."
                        + " Its step 'remember' now runs behind the repartition topic '" + MOVED_TOPIC + "'. To start the store empty, delete the topic.")
                .hasMessageEndingWith(StartupChecks.markerByHand(STATE_TOPIC));
        assertThat(kafka.producer().history()).isEmpty();
    }

    @Test
    @DisplayName("C1 passes for a changelog of a moved store with only tombstones")
    void passesForTombstonesInChangelogOfMovedStore() throws Exception {
        final var kafka = new FakeKafka().topic(MOVED_CHANGELOG, 2).record(MOVED_CHANGELOG, 0, "k", null).record(MOVED_CHANGELOG, 1, "j", null);
        final var topologies = new ArrayList<Topology>();

        start(MOVED, kafka, topologies);

        assertThat(topologies).hasSize(1);
        assertThat(kafka.values(STATE_TOPIC)).containsKey(StateRecords.MARKER_KEY);
    }

    @Test
    @DisplayName("C1 skips the changelog of a moved store when the marker exists")
    void skipsChangelogOfMovedStoreWithMarker() throws Exception {
        final var kafka = new FakeKafka().policy(STATE_TOPIC, "compact").record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER)
                .record(MOVED_CHANGELOG, 0, "k", "v");
        final var topologies = new ArrayList<Topology>();

        start(MOVED, kafka, topologies);

        assertThat(topologies).hasSize(1);
    }

    @Test
    @DisplayName("C1 stops for local files of a moved store until the state directory has the local marker, also with the marker in Kafka")
    void stopsForLocalFilesOfMovedStore() throws Exception {
        final var store = stateDirectory.resolve(APPLICATION_ID).resolve("0_0").resolve("rocksdb").resolve("s1");
        Files.createDirectories(store);
        Files.writeString(store.resolve("000010.sst"), "data");
        final var kafka = new FakeKafka().policy(STATE_TOPIC, "compact").record(STATE_TOPIC, 0, StateRecords.MARKER_KEY, MARKER);

        assertThatThrownBy(() -> start(MOVED, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("- Store 's1' has local state in ")
                .hasMessageContaining("that KSML 1.x wrote before its step moved")
                .hasMessageNotContaining(StartupChecks.markerByHand(STATE_TOPIC));

        Files.writeString(stateDirectory.resolve(APPLICATION_ID).resolve(StoreUpgrade.MARKER_FILE), "");
        final var topologies = new ArrayList<Topology>();
        start(MOVED, kafka, topologies);
        assertThat(topologies).hasSize(1);
    }

    @Test
    @DisplayName("C2 stops for records that KSML 1.x left in a repartition topic whose steps moved")
    void stopsForLagInRepartitionTopicWithMovedSteps() {
        final var kafka = new FakeKafka().record(MOVED_TOPIC, 0, "k", "a").record(MOVED_TOPIC, 0, "k", "b").committed(MOVED_TOPIC, 0, 1);

        assertThatThrownBy(() -> start(MOVED, kafka, new ArrayList<>()))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("- Repartition topic '" + MOVED_TOPIC + "' has a lag of 1 that KSML 1.x did not read (partition 0), and steps that read it"
                        + " moved in this version.")
                .hasMessageEndingWith(StartupChecks.markerByHand(STATE_TOPIC));
    }

    @Test
    @DisplayName("when C3 stops, C1 doesn't read the changelog, and the topics to drain include the repartition topic with moved steps")
    void namesRepartitionTopicWithMovedStepsWhenGroupHasMembers() {
        final var kafka = new FakeKafka().members(1).record(MOVED_CHANGELOG, 0, "k", "v");

        assertThatThrownBy(() -> start(MOVED, kafka, new ArrayList<>(), Map.of(), NO_WAIT))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("still has members")
                .hasMessageContaining("wait until these topics have no lag: '" + MOVED_TOPIC + "'.")
                .hasMessageNotContaining("has records in the changelog topic");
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
