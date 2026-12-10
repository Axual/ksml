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

import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.InternalTopics;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.store.StoreUpgrade.MovedStore;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.ContextualFixedKeyProcessor;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import tools.jackson.databind.JsonNode;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Shows what {@code topology.optimization: all} does with a value step between a key change and a repartition
 * (KAFKA-19668, parity finding F28). The optimizer moves the repartition topic directly behind the key change, so a
 * value step that it does not know as value-changing ({@code processValues}) ends up behind the repartition topic,
 * which then gets the values from before that step. KSML therefore builds value steps without stores with
 * {@code mapValues} and {@code flatMapValues}.
 */
@ExtendWith(KSMLTestExtension.class)
class KeyChangeOptimizationTest {
    private static final List<KeyValue<String, String>> ORDERS = List.of(
            KeyValue.pair("{\"id\":1}", "{\"user\":\"alice\"}"),
            KeyValue.pair("{\"id\":2}", "{\"user\":\"bob\"}"),
            KeyValue.pair("{\"id\":3}", "{\"user\":\"alice\"}"));

    @Test
    void processValuesIsMovedBehindTheRepartitionTopic() {
        // selectKey, processValues and groupByKey: the topology KSML builds for selectKey, transformValue and
        // groupByKey once selectKey uses the Kafka Streams method
        final var topology = build(stream -> stream.processValues(UserOfOrder::new, Named.as("to_user")));

        // the processValues step now runs behind the repartition topic, not before it
        assertThat(subTopologyOf(topology, "to_user")).isNotEqualTo(subTopologyOf(topology, "rekey"));

        // the repartition topic gets the JSON text instead of the user, but both are strings, so the counts are right
        assertThat(run(topology)).containsExactly(
                KeyValue.pair("alice", 1L),
                KeyValue.pair("bob", 1L),
                KeyValue.pair("alice", 2L));
    }

    @Test
    void processValuesWithOtherValueTypeFailsOnTheRepartitionTopic() {
        // the same, but the value step changes the value type: the repartition topic gets a string, written with
        // the serde of the new type
        final var topology = buildWithLongValues();
        assertThatThrownBy(() -> run(topology)).hasStackTraceContaining("ClassCastException");
    }

    @Test
    void mapValuesStaysBeforeTheRepartitionTopic() {
        // mapValues is known as value-changing, so the optimizer leaves the repartition topic where it is
        final var topology = build(stream -> stream.mapValues(UserOfOrder::user, Named.as("to_user")));
        assertThat(subTopologyOf(topology, "to_user")).isEqualTo(subTopologyOf(topology, "rekey"));
        assertThat(run(topology)).containsExactly(
                KeyValue.pair("alice", 1L),
                KeyValue.pair("bob", 1L),
                KeyValue.pair("alice", 2L));
    }

    @Test
    void ksmlTransformValueStaysBeforeTheRepartitionTopic() throws Exception {
        // KSML's convertKey uses the Kafka Streams selectKey, and a transformValue without stores uses mapValues
        withKsmlTopology("pipelines/test-convert-key-transform-value-count.yaml", topology -> {
            assertThat(subTopologyOf(topology, "test_to_user")).isEqualTo(subTopologyOf(topology, "test_rekey"));
            assertThat(run(topology)).containsExactly(
                    KeyValue.pair("{\"id\":1}", 1L),
                    KeyValue.pair("{\"id\":2}", 1L),
                    KeyValue.pair("{\"id\":3}", 1L));
        });
    }

    @Test
    void ksmlFlatMapValuesStaysBeforeTheRepartitionTopic() throws Exception {
        // a flatMapValues without stores uses the Kafka Streams flatMapValues
        withKsmlTopology("pipelines/test-convert-key-flat-map-values-count.yaml", topology -> {
            assertThat(subTopologyOf(topology, "test_to_user")).isEqualTo(subTopologyOf(topology, "test_rekey"));
            assertThat(run(topology)).containsExactly(
                    KeyValue.pair("{\"id\":1}", 1L),
                    KeyValue.pair("{\"id\":2}", 1L),
                    KeyValue.pair("{\"id\":3}", 1L));
        });
    }

    @Test
    void ksmlTransformValueWithStoreIsMovedBehindTheRepartitionTopic() throws Exception {
        // a transformValue with stores needs processValues, so it is moved like in plain Kafka Streams. The value type
        // stays the same here, so the counts are still right.
        withKsmlTopology("pipelines/test-convert-key-transform-value-with-store-count.yaml", topology -> {
            assertThat(subTopologyOf(topology, "test_remember")).isNotEqualTo(subTopologyOf(topology, "test_rekey"));
            assertThat(run(topology)).containsExactly(
                    KeyValue.pair("{\"id\":1}", 1L),
                    KeyValue.pair("{\"id\":2}", 1L),
                    KeyValue.pair("{\"id\":3}", 1L));
        });
    }

    @Test
    void ksmlTransformMetadataBehindTheRepartitionTopicKeepsItsChanges() throws Exception {
        // transformMetadata needs the record context, so it stays on processValues and is moved. The aggregation still
        // gets the timestamp and the header that it sets.
        withKsmlTopology("pipelines/test-convert-key-transform-metadata-count.yaml", topology -> {
            assertThat(subTopologyOf(topology, "test_stamp")).isNotEqualTo(subTopologyOf(topology, "test_rekey"));
            try (final var driver = new TopologyTestDriver(topology, optimizeAll())) {
                final var in = driver.createInputTopic("in", new StringSerializer(), new StringSerializer());
                final var out = driver.createOutputTopic("out", new StringDeserializer(), new LongDeserializer());
                in.pipeInput("{\"id\":1}", "{\"user\":\"alice\"}", 1000L);
                final var result = out.readRecord();
                assertThat(result.value()).isEqualTo(1L);
                assertThat(result.timestamp()).isEqualTo(1500L);
                assertThat(result.headers().lastHeader("stamped")).isNotNull();
            }
        });
    }

    @Test
    void ksmlTransformValueWithStoreAndOtherValueTypeFailsOnTheRepartitionTopic() throws Exception {
        // Canary for KAFKA-19668, documented in the upgrade guide: a transformValue with stores needs processValues, so
        // the optimizer moves it behind the repartition topic, which gets the json values with the string serde. KSML
        // 1.x ran it before the topic after a selectKey. When this fails, update F28 and the upgrade guide.
        withKsmlTopology("pipelines/test-select-key-stateful-to-string-count.yaml", topology ->
                assertThatThrownBy(() -> runOrdersWithAmount(topology, "o1", "o2", "o3")).hasStackTraceContaining("ClassCastException"));
        // the same after convertKey (F28)
        withKsmlTopology("pipelines/test-convert-key-stateful-to-string-count.yaml", topology ->
                assertThatThrownBy(() -> runOrdersWithAmount(topology, "{\"id\":1}", "{\"id\":2}", "{\"id\":3}")).hasStackTraceContaining("ClassCastException"));
    }

    @Test
    void ksmlRepartitionStepBeforeTransformValueWithOtherValueTypeAvoidsTheFailure() throws Exception {
        // the fix that the upgrade guide gives: the step runs behind a repartition topic with the serde of its input
        withKsmlTopology("pipelines/test-select-key-repartition-stateful-to-string-count.yaml", topology -> {
            assertThat(sourceTopicsOf(topology, "test_remember")).containsExactly("test_by_user-repartition");
            assertThat(runOrdersWithAmount(topology, "o1", "o2", "o3")).containsExactly(
                    KeyValue.pair("alice", 1L),
                    KeyValue.pair("bob", 1L),
                    KeyValue.pair("alice", 2L));
        });
    }

    @Test
    void ksmlSelectKeyGivesTwoAggregationsOneRepartitionTopic() throws Exception {
        // F12: KSML's selectKey uses the Kafka Streams selectKey, so the optimizer merges the repartition topics
        withKsmlTopology("pipelines/test-select-key-two-aggregations.yaml", StreamsConfig.OPTIMIZE,
                topology -> assertThat(repartitionTopicsOf(topology)).hasSize(1));
        withKsmlTopology("pipelines/test-select-key-two-aggregations.yaml", StreamsConfig.NO_OPTIMIZATION,
                topology -> assertThat(repartitionTopicsOf(topology)).hasSize(2));
    }

    @Test
    void ksmlSelectKeyWithStoreGivesTwoAggregationsOneRepartitionTopic() throws Exception {
        // a key mapper with stores needs process(), which the optimizer does not see as a key change, so KSML marks
        // the key change after it. The step and its store stay before the repartition topic.
        withKsmlTopology("pipelines/test-select-key-with-store-two-aggregations.yaml", StreamsConfig.OPTIMIZE, topology -> {
            assertThat(repartitionTopicsOf(topology)).hasSize(1);
            assertThat(sourceTopicsOf(topology, "test_rekey")).containsExactly("in");
        });
    }

    @Test
    void ksmlMarksTheKeyChangeOnlyWhenTheOptimizationMergesRepartitionTopics() throws Exception {
        withKsmlTopology("pipelines/test-select-key-with-store-two-aggregations.yaml", StreamsConfig.OPTIMIZE,
                topology -> assertThat(nodeNamesOf(topology)).contains("test_rekey", "test_rekey-key"));
        // without that optimization each aggregation has its own repartition topic after the step, as in KSML 1.x
        withKsmlTopology("pipelines/test-select-key-with-store-two-aggregations.yaml", StreamsConfig.NO_OPTIMIZATION, topology -> {
            assertThat(nodeNamesOf(topology)).contains("test_rekey").doesNotContain("test_rekey-key");
            assertThat(repartitionTopicsOf(topology)).hasSize(2);
            assertThat(sourceTopicsOf(topology, "test_rekey")).containsExactly("in");
        });
    }

    @Test
    void ksmlKeyOperationWithStoreAfterSelectKeyRunsBeforeTheRepartitionTopic() throws Exception {
        // Without the marker, Kafka Streams fails to build this topology ("Found a null keyChangingChild node"), and
        // with one aggregation it moves the second key change behind the repartition topic, which is then
        // partitioned by the first key
        withKsmlTopology("pipelines/test-select-key-then-store-key-two-aggregations.yaml", StreamsConfig.OPTIMIZE, topology -> {
            assertThat(repartitionTopicsOf(topology)).hasSize(1);
            assertThat(sourceTopicsOf(topology, "test_by_country")).containsExactly("in");
            assertThat(subTopologyOf(topology, "test_by_country-key")).isEqualTo(subTopologyOf(topology, "test_by_user"));
        });
    }

    @Test
    void ksmlStatefulStepAfterSelectKeyRunsBehindTheRepartitionTopic() throws Exception {
        // without optimization the step with a store runs before the repartition topic, on records that are still
        // partitioned by the old key, so the state of one new key can be spread over several partitions
        withKsmlTopology("pipelines/test-select-key-last-order-count.yaml", StreamsConfig.NO_OPTIMIZATION, topology -> {
            assertThat(subTopologyOf(topology, "test_remember")).isEqualTo(subTopologyOf(topology, "test_rekey"));
            assertThat(subTopologyOf(topology, "test_large")).isEqualTo(subTopologyOf(topology, "test_rekey"));
        });
        // with optimization 'all' the optimizer moves it, and the filter, behind the repartition topic, so the step
        // reads records partitioned by the new key, like in plain Kafka Streams
        withKsmlTopology("pipelines/test-select-key-last-order-count.yaml", StreamsConfig.OPTIMIZE, topology -> {
            assertThat(subTopologyOf(topology, "test_remember")).isNotEqualTo(subTopologyOf(topology, "test_rekey"));
            assertThat(subTopologyOf(topology, "test_large")).isEqualTo(subTopologyOf(topology, "test_remember"));
            assertThat(sourceTopicsOf(topology, "test_remember")).allMatch(topic -> topic.endsWith("-repartition"));
            try (final var driver = new TopologyTestDriver(topology, optimizeAll())) {
                final var in = driver.createInputTopic("in", new StringSerializer(), new StringSerializer());
                final var out = driver.createOutputTopic("out", new StringDeserializer(), new LongDeserializer());
                in.pipeInput("o1", "{\"user\":\"alice\",\"amount\":1}");
                in.pipeInput("o2", "{\"user\":\"bob\",\"amount\":2}");
                in.pipeInput("o3", "{\"user\":\"alice\",\"amount\":3}");
                assertThat(out.readKeyValuesToList()).containsExactly(KeyValue.pair("bob", 1L), KeyValue.pair("alice", 1L));
            }
        });
    }

    @Test
    void ksmlPunctuateAfterSelectKeyIsMovedBehindTheRepartitionTopic() throws Exception {
        // punctuate uses process() and gets no marker, as in Kafka Streams: the optimizer moves it and its store behind
        // the repartition topic. Records that it forwards with another key then need a repartition step of their own.
        withKsmlTopology("pipelines/test-select-key-punctuate-unnamed-count.yaml", StreamsConfig.OPTIMIZE, topology -> {
            assertThat(subTopologyOf(topology, "test_emit")).isNotEqualTo(subTopologyOf(topology, "test_by_user"));
            assertThat(sourceTopicsOf(topology, "test_emit")).allMatch(topic -> topic.endsWith("-repartition"));
        });
    }

    @Test
    void ksmlPunctuateBeforeNamedStepsStaysBeforeTheRepartitionTopic() throws Exception {
        // With named steps after it, punctuate gets pass-through nodes and a merge, so that it can forward to them by
        // name. The optimizer does not move steps across the merge, so punctuate stays before the repartition topic.
        withKsmlTopology("pipelines/test-select-key-punctuate-count.yaml", StreamsConfig.OPTIMIZE, topology -> {
            assertThat(subTopologyOf(topology, "test_emit")).isEqualTo(subTopologyOf(topology, "test_by_user"));
            assertThat(sourceTopicsOf(topology, "test_emit")).containsExactly("in");
        });
    }

    @Test
    void ksmlFindsTheStoresThatOptimizationMoves() throws Exception {
        assertThat(movedStoresOf("pipelines/test-select-key-last-order-count.yaml", StreamsConfig.OPTIMIZE))
                .containsExactly(moved("test_remember", MovedStore.Move.BEHIND));
        // without the merge KSML does not check, also not the step after convertKey that then runs before the topic
        assertThat(movedStoresOf("pipelines/test-convert-key-transform-value-with-store-count.yaml", StreamsConfig.NO_OPTIMIZATION)).isEmpty();
        // a step after a repartition step runs behind its topic on purpose
        assertThat(movedStoresOf("pipelines/test-select-key-repartition-last-order-count.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
        // a key operation with a store stays before the repartition topic, because of the marker after it
        assertThat(movedStoresOf("pipelines/test-select-key-then-store-key-two-aggregations.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
        // the store of an aggregation is not a store of a Python function
        assertThat(movedStoresOf("pipelines/test-select-key-two-aggregations.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
    }

    @Test
    void ksmlKeepsTheKsml1PlacementWithTheOptimizationThatTheMigrationGuideOffers() throws Exception {
        // only the merge of repartition topics moves steps, so the guide offers the other optimizations
        final var withoutMerge = StreamsConfig.REUSE_KTABLE_SOURCE_TOPICS + "," + StreamsConfig.SINGLE_STORE_SELF_JOIN;
        // the guide says that KSML does not check the step after convertKey, which moves before the topic
        assertThat(movedStoresOf("pipelines/test-convert-key-transform-value-with-store-count.yaml", withoutMerge)).isEmpty();
        withKsmlTopology("pipelines/test-select-key-last-order-count.yaml", withoutMerge, topology -> {
            assertThat(subTopologyOf(topology, "test_remember")).isEqualTo(subTopologyOf(topology, "test_rekey"));
            assertThat(sourceTopicsOf(topology, "test_remember")).containsExactly("in");
        });
        withKsmlTopology("pipelines/test-select-key-with-store-two-aggregations.yaml", withoutMerge, topology -> {
            assertThat(nodeNamesOf(topology)).contains("test_rekey").doesNotContain("test_rekey-key");
            assertThat(repartitionTopicsOf(topology)).hasSize(2);
        });
    }

    @Test
    void ksmlLeavesOutTheStoresAfterAKeyChangeThatKsml1ShowedToKafkaStreams() throws Exception {
        // KSML 1.x built convertKey with selectKey too, so the step with the store ran behind the repartition topic already
        assertThat(movedStoresOf("pipelines/test-convert-key-transform-value-with-store-count.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
        // so did toStream with a mapper, where Kafka Streams adds a selectKey with a generated name
        assertThat(movedStoresOf("pipelines/test-table-to-stream-mapper-last-order-count.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
        // the nearest key change before the repartition topic decides: here convertKey
        assertThat(movedStoresOf("pipelines/test-select-key-convert-key-last-order-count.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
        // a groupBy changes the key itself, in KSML 1.x too, so the step before it stays before the repartition topic
        assertThat(movedStoresOf("pipelines/test-convert-key-store-group-by-count.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
        // KSML 1.x built convertValue with mapValues, so Kafka Streams kept the repartition topic before the groupByKey
        assertThat(movedStoresOf("pipelines/test-convert-key-convert-value-key-step-with-store-count.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
    }

    @Test
    void ksmlFindsTheStoresAfterAKeyChangeThatKsml1ShowedToKafkaStreams() throws Exception {
        // here selectKey, which KSML 1.x built with process(), so the step now runs behind a topic after another key change
        assertThat(movedStoresOf("pipelines/test-convert-key-select-key-last-order-count.yaml", StreamsConfig.OPTIMIZE))
                .containsExactly(moved("test_remember", MovedStore.Move.LATER_KEY));
        // the marker of the key operation puts the repartition topic after it, in 1.x it was after convertKey
        assertThat(movedStoresOf("pipelines/test-convert-key-key-step-with-store-count.yaml", StreamsConfig.OPTIMIZE))
                .containsExactly(moved("test_by_user", MovedStore.Move.BEFORE));
        // selectKey without stores puts the repartition topic after it, in 1.x it was after convertKey
        assertThat(movedStoresOf("pipelines/test-convert-key-store-select-key-count.yaml", StreamsConfig.OPTIMIZE))
                .containsExactly(moved("test_remember", MovedStore.Move.BEFORE));
        // a transformValue or flatMapValues without stores now keeps all steps before the repartition topic. KSML 1.x
        // built it with processValues(), so Kafka Streams moved the steps behind the topic after convertKey
        assertThat(movedStoresOf("pipelines/test-convert-key-value-step-store-count.yaml", StreamsConfig.OPTIMIZE))
                .containsExactly(moved("test_remember", MovedStore.Move.BEFORE));
        assertThat(movedStoresOf("pipelines/test-convert-key-flat-map-values-store-count.yaml", StreamsConfig.OPTIMIZE))
                .containsExactly(moved("test_remember", MovedStore.Move.BEFORE));
    }

    @Test
    void ksmlIsNotSureOfAStoreAfterAMerge() throws Exception {
        // Kafka Streams follows one input of the merge to find the key change, and the check can not tell which
        assertThat(movedStoresOf("pipelines/test-select-key-merge-last-order-count.yaml", StreamsConfig.OPTIMIZE))
                .isNotEmpty()
                .noneMatch(MovedStore::sure);
    }

    @Test
    void kafkaStreamsPutsTheRepartitionTopicAfterTheNearestKeyChangeUnlessAValueChangeIsNearer() {
        // The rule that the check applies to the steps as KSML 1.x built them: convertKey as selectKey, key
        // operations with process(), value operations with processValues(), and convertValue with mapValues()
        final var keyStep = build(rekeyed -> rekeyed.process(KeyOfOrder::new, Named.as("by_user")));
        assertThat(subTopologyOf(keyStep, "by_user")).isNotEqualTo(subTopologyOf(keyStep, "rekey"));
        final var valueSteps = build(rekeyed -> rekeyed
                .processValues(UserOfOrder::new, Named.as("amount"))
                .processValues(UserOfOrder::new, Named.as("remember")));
        assertThat(subTopologyOf(valueSteps, "remember")).isNotEqualTo(subTopologyOf(valueSteps, "rekey"));
        final var convertedValue = build(rekeyed -> rekeyed
                .mapValues(value -> value, Named.as("to_json"))
                .process(KeyOfOrder::new, Named.as("by_user")));
        assertThat(subTopologyOf(convertedValue, "by_user")).isEqualTo(subTopologyOf(convertedValue, "rekey"));
    }

    private static MovedStore moved(String step, MovedStore.Move move) {
        return new MovedStore("last_order", step, "test_group-repartition", move, true);
    }

    @Test
    void ksmlLeavesOutTheUserTopicsWhoseNameEndsWithRepartition() throws Exception {
        // the step reads a user topic named like a repartition topic, so nothing moved behind it
        assertThat(movedStoresOf("pipelines/test-user-repartition-topic-last-order.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
        // also when the definition writes the topic, so that the topology has a sink for it
        assertThat(movedStoresOf("pipelines/test-user-repartition-topic-written-last-order.yaml", StreamsConfig.OPTIMIZE)).isEmpty();
    }

    private static List<MovedStore> movedStoresOf(String resource, String optimization) throws Exception {
        try (final var generator = new TopologyGenerator("app", optimization, PythonContextConfig.builder().build())) {
            final var uri = ClassLoader.getSystemResource(resource).toURI();
            final var yaml = YAMLObjectMapper.INSTANCE.readValue(Files.readString(Paths.get(uri)), JsonNode.class);
            final var definition = new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(yaml, "test"));
            final var props = new Properties();
            props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, optimization);
            generator.create(TestStreamsBuilder.create(props), Map.of("definition", definition));
            return generator.movedStores();
        }
    }

    private interface TopologyCheck {
        void check(Topology topology);
    }

    private static void withKsmlTopology(String resource, TopologyCheck check) throws Exception {
        withKsmlTopology(resource, StreamsConfig.OPTIMIZE, check);
    }

    private static void withKsmlTopology(String resource, String optimization, TopologyCheck check) throws Exception {
        try (final var generator = new TopologyGenerator("app", optimization, PythonContextConfig.builder().build())) {
            final var uri = ClassLoader.getSystemResource(resource).toURI();
            final var yaml = YAMLObjectMapper.INSTANCE.readValue(Files.readString(Paths.get(uri)), JsonNode.class);
            final var definition = new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(yaml, "test"));
            final var props = new Properties();
            props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, optimization);
            final var topology = generator.create(TestStreamsBuilder.create(props), Map.of("definition", definition));
            ExecutionContext.INSTANCE.internalTopicNames().set(InternalTopics.serdeNamesOf(topology.describe(), "app"));
            try {
                check.check(topology);
            } finally {
                ExecutionContext.INSTANCE.internalTopicNames().set(null);
            }
        }
    }

    private static Topology build(UnaryOperator<KStream<String, String>> valueStep) {
        final var builder = new StreamsBuilder();
        final var rekeyed = builder.stream("in", Consumed.with(Serdes.String(), Serdes.String()))
                .selectKey((k, v) -> UserOfOrder.user(v), Named.as("rekey"));
        valueStep.apply(rekeyed)
                .groupByKey(Grouped.with("group", Serdes.String(), Serdes.String()))
                .count(Named.as("count"), Materialized.as("count_store"))
                .toStream(Named.as("to_stream"))
                .to("out", Produced.with(Serdes.String(), Serdes.Long()));
        return builder.build(optimizeAll());
    }

    private static Topology buildWithLongValues() {
        final var builder = new StreamsBuilder();
        builder.stream("in", Consumed.with(Serdes.String(), Serdes.String()))
                .selectKey((k, v) -> UserOfOrder.user(v), Named.as("rekey"))
                .processValues(LengthOfOrder::new, Named.as("to_length"))
                .groupByKey(Grouped.with("group", Serdes.String(), Serdes.Long()))
                .count(Named.as("count"), Materialized.as("count_store"))
                .toStream(Named.as("to_stream"))
                .to("out", Produced.with(Serdes.String(), Serdes.Long()));
        return builder.build(optimizeAll());
    }

    private static List<KeyValue<String, Long>> run(Topology topology) {
        try (final var driver = new TopologyTestDriver(topology, optimizeAll())) {
            final var in = driver.createInputTopic("in", new StringSerializer(), new StringSerializer());
            final var out = driver.createOutputTopic("out", new StringDeserializer(), new LongDeserializer());
            ORDERS.forEach(order -> in.pipeInput(order.key, order.value));
            return out.readKeyValuesToList();
        }
    }

    // Orders o1 to o3 of alice, bob and alice, with an amount, under the given keys
    private static List<KeyValue<String, Long>> runOrdersWithAmount(Topology topology, String... keys) {
        try (final var driver = new TopologyTestDriver(topology, optimizeAll())) {
            final var in = driver.createInputTopic("in", new StringSerializer(), new StringSerializer());
            final var out = driver.createOutputTopic("out", new StringDeserializer(), new LongDeserializer());
            in.pipeInput(keys[0], "{\"user\":\"alice\",\"amount\":1}");
            in.pipeInput(keys[1], "{\"user\":\"bob\",\"amount\":2}");
            in.pipeInput(keys[2], "{\"user\":\"alice\",\"amount\":3}");
            return out.readKeyValuesToList();
        }
    }

    private static Properties optimizeAll() {
        final var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        return props;
    }

    private static Set<String> repartitionTopicsOf(Topology topology) {
        return topology.describe().subtopologies().stream()
                .flatMap(subTopology -> subTopology.nodes().stream())
                .filter(TopologyDescription.Source.class::isInstance)
                .flatMap(source -> ((TopologyDescription.Source) source).topicSet().stream())
                .filter(topic -> topic.endsWith("-repartition"))
                .collect(Collectors.toSet());
    }

    private static Set<String> sourceTopicsOf(Topology topology, String nodeName) {
        final var id = subTopologyOf(topology, nodeName);
        return topology.describe().subtopologies().stream()
                .filter(subTopology -> subTopology.id() == id)
                .flatMap(subTopology -> subTopology.nodes().stream())
                .filter(TopologyDescription.Source.class::isInstance)
                .flatMap(source -> ((TopologyDescription.Source) source).topicSet().stream())
                .collect(Collectors.toSet());
    }

    private static Set<String> nodeNamesOf(Topology topology) {
        return topology.describe().subtopologies().stream()
                .flatMap(subTopology -> subTopology.nodes().stream())
                .map(TopologyDescription.Node::name)
                .collect(Collectors.toSet());
    }

    private static int subTopologyOf(Topology topology, String nodeName) {
        for (final TopologyDescription.Subtopology subTopology : topology.describe().subtopologies()) {
            if (subTopology.nodes().stream().anyMatch(node -> node.name().equals(nodeName))) return subTopology.id();
        }
        throw new AssertionError("No node " + nodeName + " in " + topology.describe());
    }

    /** Takes the user out of the JSON text, like a KSML transformValue that reads {@code value["user"]}. */
    private static class UserOfOrder extends ContextualFixedKeyProcessor<String, String, String> {
        static String user(String order) {
            return order.replaceAll(".*\"user\":\"([^\"]*)\".*", "$1");
        }

        @Override
        public void process(FixedKeyRecord<String, String> rec) {
            context().forward(rec.withValue(user(rec.value())));
        }
    }

    /** Keeps the key, as a KSML 1.x key operation that Kafka Streams did not see change it. */
    private static class KeyOfOrder extends ContextualProcessor<String, String, String, String> {
        @Override
        public void process(Record<String, String> rec) {
            context().forward(rec);
        }
    }

    private static class LengthOfOrder extends ContextualFixedKeyProcessor<String, String, Long> {
        @Override
        public void process(FixedKeyRecord<String, String> rec) {
            context().forward(rec.withValue((long) rec.value().length()));
        }
    }
}
