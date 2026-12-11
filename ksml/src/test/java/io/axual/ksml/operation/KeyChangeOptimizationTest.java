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
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import tools.jackson.databind.JsonNode;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Shows what {@code topology.optimization: all} does with a value step between a key change and a repartition
 * (KAFKA-19668, parity finding F29). The optimizer moves the repartition topic directly behind the key change, so a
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
        // 1.x did the same after convertKey. When this fails, update F29 and the upgrade guide.
        withKsmlTopology("pipelines/test-convert-key-stateful-to-string-count.yaml", topology ->
                assertThatThrownBy(() -> runOrdersWithAmount(topology, "{\"id\":1}", "{\"id\":2}", "{\"id\":3}")).hasStackTraceContaining("ClassCastException"));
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

    private static class LengthOfOrder extends ContextualFixedKeyProcessor<String, String, Long> {
        @Override
        public void process(FixedKeyRecord<String, String> rec) {
            context().forward(rec.withValue((long) rec.value().length()));
        }
    }
}
