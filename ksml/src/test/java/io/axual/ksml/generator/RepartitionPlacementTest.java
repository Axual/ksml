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
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.testutil.KSMLTestExtension;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rule of "Which stores and steps moved" (AXPD-13074) against the topology that Kafka Streams builds: for
 * 2.0, the rule must give the same side of the repartition topic for each step as the built topology. If a later
 * Kafka Streams places the topic in another way, this test fails. The scenarios are the parity cases C41, C55 to C60
 * and the examples of the design. The 1.x side is checked by MigrationChecksUpgradeIT with a KSML 1.x image.
 */
@ExtendWith(KSMLTestExtension.class)
class RepartitionPlacementTest {
    private static final String NAMESPACE = "test";

    private static final String HEADER = """
            streams:
              input:
                topic: in
                keyType: string
                valueType: string
              other:
                topic: in2
                keyType: string
                valueType: string
            stores:
              s1:
                type: keyValue
                keyType: string
                valueType: string
              s2:
                type: keyValue
                keyType: string
                valueType: string
              s3:
                type: keyValue
                keyType: string
                valueType: string
            pipelines:
            """;

    // The short name without the trailing store "s" and number
    private static String baseName(String name) {
        var end = name.endsWith("s") ? name.length() - 1 : name.length();
        while (end > 0 && Character.isDigit(name.charAt(end - 1))) end--;
        return name.substring(0, end);
    }

    // The steps, by short name: k = key operation, ck = convertKey, cv = convertValue, tv = transformValue, f = filter.
    // A trailing "s" gives the step a store
    private static String step(String name) {
        final var store = name.endsWith("s") ? """
                          stores:
                            - %s
                """.formatted(STORES.get(name)) : "";
        final var base = baseName(name);
        return switch (base) {
            case "k" -> """
                      - type: transformKey
                        name: %s
                        mapper:
                          resultType: string
                          expression: value
                %s""".formatted(name, store);
            case "ck" -> """
                      - type: convertKey
                        name: %s
                        into: string
                """.formatted(name);
            case "cv" -> """
                      - type: convertValue
                        name: %s
                        into: string
                """.formatted(name);
            case "tv" -> """
                      - type: transformValue
                        name: %s
                        mapper:
                          resultType: string
                          expression: value
                %s""".formatted(name, store);
            case "f" -> """
                      - type: filter
                        name: %s
                        if:
                          expression: True
                """.formatted(name);
            default -> throw new IllegalArgumentException(name);
        };
    }

    private static final Map<String, String> STORES = Map.of("tvs", "s1", "tv1s", "s1", "tv2s", "s2", "ks", "s3", "k2s", "s3");

    // A pipeline from input through the steps, then a groupByKey and count named after the pipeline
    private static String pipeline(String name, String from, String... steps) {
        final var via = Arrays.stream(steps).map(RepartitionPlacementTest::step).collect(Collectors.joining());
        return """
                  %s:
                    from: %s
                    via:
                %s      - type: groupByKey
                        name: %s_group
                      - type: count
                        name: %s_count
                      - type: toStream
                        name: %s_to_stream
                    forEach:
                      code: print(key)
                """.formatted(name, from, via, name, name, name);
    }

    // A pipeline from input through the steps that saves the stream with as:
    private static String saved(String name, String as, String... steps) {
        final var via = Arrays.stream(steps).map(RepartitionPlacementTest::step).collect(Collectors.joining());
        return """
                  %s:
                    from: input
                    via:
                %s    as: %s
                """.formatted(name, via, as);
    }

    static Stream<Arguments> scenarios() {
        return Stream.of(
                // Guide case 1 (C59 with a store step): key operation, filter, transformValue with store, groupByKey
                Arguments.of("case 1", pipeline("p", "input", "k", "f", "tvs"), Set.of("f", "tvs")),
                // C58: key operation, transformValue without store, groupByKey
                Arguments.of("C58", pipeline("p", "input", "k", "tv"), Set.of()),
                // C55: convertKey, transformValue without store, groupByKey
                Arguments.of("C55", pipeline("p", "input", "ck", "tv"), Set.of("tv")),
                // Guide case 2: convertKey, store step, key operation with store, store step, groupByKey
                Arguments.of("case 2", pipeline("p", "input", "ck", "tv1s", "ks", "tv2s"), Set.of("tv1s", "ks")),
                // Guide case 3: convertKey, transformValue without store, store step, groupByKey
                Arguments.of("case 3", pipeline("p", "input", "ck", "tv", "tvs"), Set.of("tv", "tvs")),
                // convertKey, convertValue, store step: nothing changes
                Arguments.of("convertValue", pipeline("p", "input", "ck", "cv", "tvs"), Set.of()),
                // convertKey, store step: already behind in 1.x
                Arguments.of("convertKey", pipeline("p", "input", "ck", "tvs"), Set.of()),
                // C41, C56, C57: key operation, two groupByKey through as:
                Arguments.of("C41", saved("a", "keyed", "k") + pipeline("g1", "keyed") + pipeline("g2", "keyed"), Set.of()),
                // C60: key operation, key operation with store, two groupByKey through as:
                Arguments.of("C60", saved("a", "keyed", "k", "k2s") + pipeline("g1", "keyed") + pipeline("g2", "keyed"), Set.of()),
                // Item 8: key operation, one groupByKey, and a filter and store step before the other
                Arguments.of("item 8", saved("a", "keyed", "k") + pipeline("g1", "keyed") + pipeline("g2", "keyed", "f", "tvs"), Set.of("f", "tvs")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    @DisplayName("gives the side of the repartition topic of the built topology for 2.0, and the steps that moved")
    void matchesBuiltTopology(String scenario, String pipelines, Set<String> moved) {
        final var definition = parse(HEADER + pipelines);
        final var description = build(definition);
        final var placement = RepartitionPlacement.of(List.of(definition));

        final var behindInTopology = behindRepartitionTopic(description);
        for (final var step : placement.placed()) {
            assertThat(placement.isBehind(step, RepartitionPlacement.Version.V2))
                    .as("%s: side of %s in 2.0", scenario, step)
                    .isEqualTo(behindInTopology.getOrDefault(step, false));
        }
        assertThat(placement.moved()).as(scenario).containsExactlyInAnyOrderElementsOf(moved.stream().map(step -> NAMESPACE + "_" + step).toList());
        assertThat(placement.unplaced()).isEmpty();
    }

    @org.junit.jupiter.api.Test
    @DisplayName("doesn't place the topic after a merge, and names the steps of the pipeline")
    void doesNotPlaceAfterMerge() {
        final var pipelines = """
                  p:
                    from: input
                    via:
                      - type: transformKey
                        name: k
                        mapper:
                          resultType: string
                          expression: value
                      - type: merge
                        name: m
                        stream: other
                      - type: transformValue
                        name: tvs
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
                    forEach:
                      code: print(key)
                """;
        final var definition = parse(HEADER + pipelines);
        build(definition);

        final var placement = RepartitionPlacement.of(List.of(definition));

        assertThat(placement.moved()).isEmpty();
        assertThat(placement.unplaced()).containsOnlyKeys("test_k", "test_m", "test_tvs").containsValue("p");
    }

    @org.junit.jupiter.api.Test
    @DisplayName("moves nothing for groupBy, which has its own key change, and for repartition")
    void movesNothingForOwnTopics() {
        final var pipelines = """
                  p:
                    from: input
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
                      - type: repartition
                        name: r
                      - type: transformValue
                        name: tvs
                        mapper:
                          resultType: string
                          expression: value
                          stores:
                            - s1
                      - type: groupBy
                        name: p_group
                        mapper:
                          resultType: string
                          expression: value
                      - type: count
                        name: p_count
                      - type: toStream
                        name: p_to_stream
                    forEach:
                      code: print(key)
                """;
        final var definition = parse(HEADER + pipelines);
        build(definition);

        assertThat(RepartitionPlacement.of(List.of(definition)).moved()).isEmpty();
    }

    @org.junit.jupiter.api.Test
    @DisplayName("gives the stores of the moved steps, the side they moved to, and the repartition topic in 2.0")
    void givesMovedStoresAndTopics() {
        // case 1: the store step moved behind the topic after the key operation
        final var behind = placementOf(pipeline("p", "input", "k", "f", "tvs"));
        assertThat(behind.movedStores()).singleElement().satisfies(store -> {
            assertThat(store.store()).isEqualTo("s1");
            assertThat(store.step()).isEqualTo("tvs");
            assertThat(store.behind()).isTrue();
            assertThat(store.topic()).startsWith("app-test_").endsWith("-repartition");
        });
        assertThat(behind.movedTopics()).containsExactly(behind.movedStores().getFirst().topic());

        // case 2: the store steps before the key operation with store moved in front of its topic
        final var front = placementOf(pipeline("p", "input", "ck", "tv1s", "ks", "tv2s"));
        assertThat(front.movedStores()).extracting(MigrationPlacement.MovedStore::store, MigrationPlacement.MovedStore::behind)
                .containsExactlyInAnyOrder(org.assertj.core.groups.Tuple.tuple("s1", false), org.assertj.core.groups.Tuple.tuple("s3", false));
        assertThat(front.movedTopics()).hasSize(1).allSatisfy(topic -> assertThat(topic).startsWith("app-test_").endsWith("-repartition"));
    }

    @org.junit.jupiter.api.Test
    @DisplayName("keeps the stores of a step whose name starts with the name of a moved step and \"-\" out of the moved stores")
    void keepsStepWithLongerNameApart() {
        final var placement = placementOf(pipeline("p", "input", "k", "f", "tvs") + """
                  q:
                    from: other
                    via:
                      - type: transformValue
                        name: tvs-other
                        mapper:
                          resultType: string
                          expression: value
                          stores:
                            - s2
                      - type: groupByKey
                        name: q_group
                      - type: count
                        name: q_count
                      - type: toStream
                        name: q_to_stream
                    forEach:
                      code: print(key)
                """);

        assertThat(placement.movedStores()).extracting(MigrationPlacement.MovedStore::store).containsExactly("s1");
    }

    @org.junit.jupiter.api.Test
    @DisplayName("moves nothing without merge.repartition.topics")
    void movesNothingWithoutOptimization() {
        final var definition = parse(HEADER + pipeline("p", "input", "k", "f", "tvs"));
        try (final var generator = new TopologyGenerator("app", StreamsConfig.NO_OPTIMIZATION, PythonContextConfig.builder().build())) {
            generator.create(TestStreamsBuilder.create(new Properties()), Map.of("definition", definition));
            assertThat(generator.migrationPlacement()).isEqualTo(MigrationPlacement.NONE);
        }
    }

    private static MigrationPlacement placementOf(String pipelines) {
        final var definition = parse(HEADER + pipelines);
        try (final var generator = new TopologyGenerator("app", StreamsConfig.OPTIMIZE, PythonContextConfig.builder().build())) {
            final var props = new Properties();
            props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
            generator.create(TestStreamsBuilder.create(props), Map.of("definition", definition));
            return generator.migrationPlacement();
        }
    }

    private static TopologyDefinition parse(String yaml) {
        return new TopologyDefinitionParser(NAMESPACE).parse(ParseNode.fromRoot(io.axual.ksml.generator.YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), NAMESPACE));
    }

    private static TopologyDescription build(TopologyDefinition definition) {
        try (final var generator = new TopologyGenerator("app", StreamsConfig.OPTIMIZE, PythonContextConfig.builder().build())) {
            final var props = new Properties();
            props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
            return generator.create(TestStreamsBuilder.create(props), Map.of("definition", definition)).describe();
        }
    }

    // For each processor, without the suffixes of the extra processors of a step: whether its sub-topology reads a
    // repartition topic
    private static Map<String, Boolean> behindRepartitionTopic(TopologyDescription description) {
        final var result = new HashMap<String, Boolean>();
        for (final var subtopology : description.subtopologies()) {
            final var behind = subtopology.nodes().stream().anyMatch(node -> node instanceof TopologyDescription.Source source
                    && source.topicSet() != null && source.topicSet().stream().anyMatch(topic -> topic.endsWith("-repartition")));
            for (final var node : subtopology.nodes()) {
                final var name = node.name().endsWith("-key") ? node.name().substring(0, node.name().length() - 4) : node.name();
                result.merge(name, behind, Boolean::logicalOr);
            }
        }
        return result;
    }
}
