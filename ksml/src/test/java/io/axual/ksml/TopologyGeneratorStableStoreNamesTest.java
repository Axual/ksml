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

import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyConfig;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static io.axual.ksml.testutil.TopologyTestUtil.APPLICATION_ID;
import static io.axual.ksml.testutil.TopologyTestUtil.description;
import static io.axual.ksml.testutil.TopologyTestUtil.parse;
import static io.axual.ksml.testutil.TopologyTestUtil.registerBinaryNotation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Stores and internal topics keep their names when other parts of the definition change (AXPD-12452). */
class TopologyGeneratorStableStoreNamesTest {
    private static final String STREAMS = """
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
              click_counts:
                topic: click_counts
                keyType: string
                valueType: long
              page_counts:
                topic: page_counts
                keyType: string
                valueType: long
              view_counts:
                topic: view_counts
                keyType: string
                valueType: long
            pipelines:
            """;

    private static final String COUNT_CLICKS = """
              count_clicks:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream
                to: click_counts
            """;

    private static final String COUNT_CLICKS_WITH_PEEK = """
              count_clicks:
                from: clicks
                via:
                  - type: peek
                    forEach:
                      code: log.info("click - key={}", key)
                  - type: groupByKey
                  - type: count
                  - type: toStream
                to: click_counts
            """;

    private static final String COUNT_PAGES = """
              count_pages:
                from: pages
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream
                to: page_counts
            """;

    private static final String COUNT_VIEWS = """
              count_views:
                from: views
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream
                to: view_counts
            """;

    @BeforeAll
    static void registerNotations() {
        registerBinaryNotation();
    }

    @Test
    @DisplayName("adding a pipeline above keeps the store names of a pipeline (the ticket's repro)")
    void pipelineAddedAbove() {
        assertThat(namesOf(description(STREAMS + COUNT_PAGES + COUNT_CLICKS), "clicks"))
                .isEqualTo(namesOf(description(STREAMS + COUNT_CLICKS), "clicks"));
    }

    @Test
    @DisplayName("removing a pipeline keeps the store names of the other pipelines")
    void pipelineRemoved() {
        final var before = description(STREAMS + COUNT_PAGES + COUNT_VIEWS + COUNT_CLICKS);
        final var after = description(STREAMS + COUNT_PAGES + COUNT_CLICKS);

        assertThat(namesOf(after, "pages")).isEqualTo(namesOf(before, "pages"));
        assertThat(namesOf(after, "clicks")).isEqualTo(namesOf(before, "clicks"));
    }

    @Test
    @DisplayName("reordering pipelines keeps their store names")
    void pipelinesReordered() {
        final var before = description(STREAMS + COUNT_PAGES + COUNT_CLICKS);
        final var after = description(STREAMS + COUNT_CLICKS + COUNT_PAGES);

        assertThat(namesOf(after, "pages")).isEqualTo(namesOf(before, "pages"));
        assertThat(namesOf(after, "clicks")).isEqualTo(namesOf(before, "clicks"));
    }

    @Test
    @DisplayName("adding a peek at the start of a pipeline keeps its store names")
    void peekAdded() {
        assertThat(namesOf(description(STREAMS + COUNT_CLICKS_WITH_PEEK), "clicks"))
                .isEqualTo(namesOf(description(STREAMS + COUNT_CLICKS), "clicks"));
    }

    private static final String COUNT_CLICKS_WITH_PUNCTUATE = """
              count_clicks:
                from: clicks
                via:
                  - type: punctuate
                    interval: 1m
                    punctuationType: wallClockTime
                    punctuator:
                      code: pass
                  - type: groupByKey
                  - type: count
                  - type: toStream
                to: click_counts
            """;

    @Test
    @DisplayName("adding a punctuate before a count keeps its store name, and the repartition topic it adds has a stable name")
    void punctuateAdded() {
        final var withPunctuate = description(STREAMS + COUNT_CLICKS_WITH_PUNCTUATE);
        final var names = namesOf(withPunctuate, "clicks");

        assertThat(storeNamesOf(withPunctuate)).isEqualTo(storeNamesOf(description(STREAMS + COUNT_CLICKS)));
        // Kafka Streams treats the output of punctuate as re-keyed, so groupByKey repartitions
        assertThat(names).anyMatch(name -> name.endsWith("-repartition"));
        assertNotGenerated(names);
        assertThat(namesOf(description(STREAMS + COUNT_PAGES + COUNT_CLICKS_WITH_PUNCTUATE), "clicks")).isEqualTo(names);
    }

    @Test
    @DisplayName("a second count without name: in a pipeline fails, because its name _2 follows the order of the counts")
    void secondCountInPipeline() {
        final var twoCounts = STREAMS + """
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                      - type: toStream
                      - type: groupByKey
                      - type: count
                      - type: toStream
                    to: click_counts
                """;

        assertThatThrownBy(() -> description(twoCounts))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("store stable_count_clicks_count_2 -> name: count_clicks_count_2");
    }

    private static final String JOIN_STREAMS = """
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
              other_views:
                topic: other_views
                keyType: string
                valueType: string
              out_clicks:
                topic: out_clicks
                keyType: string
                valueType: string
              out_pages:
                topic: out_pages
                keyType: string
                valueType: string
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: string
              accounts:
                topic: accounts
                keyType: string
                valueType: string
              other_customers:
                topic: other_customers
                keyType: string
                valueType: string
              other_accounts:
                topic: other_accounts
                keyType: string
                valueType: string
            pipelines:
            """;

    private static final String PEEK = """
                  - type: peek
                    forEach:
                      code: log.info("key={}", key)
            """;

    /**
     * A stream-stream join of the given type with stores declared without a name, after a key change so that Kafka
     * Streams repartitions the input. The test declares both stores.
     */
    private static String streamJoin(String pipeline, String from, String other, String to, String joinType, boolean peek) {
        final var stores = """
                        thisStore:
                          type: window
                          windowSize: 2m
                          retention: 2m
                          retainDuplicates: true
                        otherStore:
                          type: window
                          windowSize: 2m
                          retention: 2m
                          retainDuplicates: true
                """;
        return """
                  %s:
                    from: %s
                    via:
                %s      - type: transformKey
                        mapper:
                          resultType: string
                          expression: value
                      - type: %s
                        stream: %s
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                        timeDifference: 1m
                        grace: 0s
                %s    to: %s
                """.formatted(pipeline, from, peek ? PEEK : "", joinType, other, stores, to);
    }

    /** A foreign-key join of the given type of a table made from the stream, with another table. */
    private static String foreignKeyJoin(String pipeline, String from, String other, String to, String joinType, boolean peek) {
        return """
                  %s:
                    from: %s
                    via:
                %s      - type: toTable
                      - type: %s
                        table: %s
                        foreignKeyExtractor:
                          resultType: string
                          expression: value
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                      - type: toStream
                    to: %s
                """.formatted(pipeline, from, peek ? PEEK : "", joinType, other, to);
    }

    /** A stream-table join with another table, after a key change so that Kafka Streams repartitions the input. */
    private static String streamTableJoin(String pipeline, String from, String other, String to, boolean peek) {
        return """
                  %s:
                    from: %s
                    via:
                %s      - type: transformKey
                        mapper:
                          resultType: string
                          expression: value
                      - type: join
                        table: %s
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                    to: %s
                """.formatted(pipeline, from, peek ? PEEK : "", other, to);
    }

    private static String repartition(String pipeline, String from, String to, boolean peek) {
        return """
                  %s:
                    from: %s
                    via:
                %s      - type: repartition
                    to: %s
                """.formatted(pipeline, from, peek ? PEEK : "", to);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"join", "leftJoin", "outerJoin"})
    @DisplayName("adding a pipeline above keeps the store and topic names of a stream-stream join with stores without a name")
    void streamJoinPipelineAddedAbove(String joinType) {
        assertStableWhenPipelineAddedAbove(
                streamJoin("join_pages", "pages", "other_views", "out_pages", joinType, false),
                streamJoin("join_clicks", "clicks", "views", "out_clicks", joinType, false));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"join", "leftJoin", "outerJoin"})
    @DisplayName("adding a peek before a stream-stream join keeps the names of its stores without a name and its topics")
    void streamJoinPeekAdded(String joinType) {
        assertStableWhenPeekAdded(
                streamJoin("join_clicks", "clicks", "views", "out_clicks", joinType, false),
                streamJoin("join_clicks", "clicks", "views", "out_clicks", joinType, true));
    }

    private static String streamJoinWithoutStores(String pipeline, String from, String other, String to, String joinType, boolean peek) {
        final var join = streamJoin(pipeline, from, other, to, joinType, peek);
        return join.substring(0, join.indexOf("        thisStore:")) + join.substring(join.indexOf("    to: "));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"join", "leftJoin", "outerJoin"})
    @DisplayName("adding a pipeline above or a peek keeps the store and topic names of a stream-stream join without stores")
    void streamJoinWithoutStoresIsStable(String joinType) {
        assertStableWhenPipelineAddedAbove(
                streamJoinWithoutStores("join_pages", "pages", "other_views", "out_pages", joinType, false),
                streamJoinWithoutStores("join_clicks", "clicks", "views", "out_clicks", joinType, false));
        assertStableWhenPeekAdded(
                streamJoinWithoutStores("join_clicks", "clicks", "views", "out_clicks", joinType, false),
                streamJoinWithoutStores("join_clicks", "clicks", "views", "out_clicks", joinType, true));
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "join, -this-join-store, -other-join-store, ",
            "leftJoin, -this-join-store, -outer-other-join-store, -left-shared-join-store",
            "outerJoin, -outer-this-join-store, -outer-other-join-store, -outer-shared-join-store"})
    @DisplayName("Kafka Streams names the stores of a stream-stream join without stores after the operation")
    void streamJoinWithoutStoresStoreNames(String joinType, String thisSuffix, String otherSuffix, String sharedSuffix) {
        final var operation = "stable_join_clicks_" + joinType;
        final var expected = new TreeSet<>(List.of(operation + thisSuffix, operation + otherSuffix));
        if (sharedSuffix != null) expected.add(operation + sharedSuffix);
        assertThat(storeNamesOf(description(JOIN_STREAMS + streamJoinWithoutStores("join_clicks", "clicks", "views", "out_clicks", joinType, false))))
                .isEqualTo(expected);
    }

    @Test
    @DisplayName("a stream-stream join with only a this store names the other store after it")
    void streamJoinWithOnlyThisStore() {
        final var join = streamJoinWithStores("outerJoin");
        final var onlyThis = join.substring(0, join.indexOf("        otherStore:")) + join.substring(join.indexOf("    to: "));
        assertThat(storeNamesOf(description(JOIN_STREAMS + onlyThis)))
                .containsExactlyInAnyOrder("join_this", "join_this-outer-other-join-store", "join_this-outer-shared-join-store");
    }

    @Test
    @DisplayName("adding a pipeline above or a peek keeps the store name of an aggregate without a store")
    void aggregateWithoutStoreIsStable() {
        final var aggregate = """
                  sum_clicks:
                    from: clicks
                    via:
                %s      - type: groupByKey
                      - type: aggregate
                        initializer:
                          expression: "''"
                          resultType: string
                        aggregator:
                          expression: aggregatedValue + value
                          resultType: string
                      - type: toStream
                    to: out_clicks
                """;
        assertStableWhenPipelineAddedAbove(
                repartition("repartition_pages", "pages", "out_pages", false),
                aggregate.formatted(""));
        assertStableWhenPeekAdded(aggregate.formatted(""), aggregate.formatted(PEEK));
        assertThat(namesOf(description(JOIN_STREAMS + aggregate.formatted("")), "clicks")).contains("stable_sum_clicks_aggregate");
    }

    @Test
    @DisplayName("the stores of a stream-stream join without a name get the operation name with _this and _other")
    void streamJoinStoreNames() {
        assertThat(namesOf(description(JOIN_STREAMS + streamJoin("join_clicks", "clicks", "views", "out_clicks", "outerJoin", false)), "clicks"))
                .contains("stable_join_clicks_outerJoin_this",
                        "stable_join_clicks_outerJoin_other",
                        "stable_join_clicks_outerJoin_this-outer-shared-join-store");
    }

    @Test
    @DisplayName("the topic of a repartition is named after the pipeline and the type")
    void repartitionTopicName() {
        assertThat(namesOf(description(JOIN_STREAMS + repartition("repartition_clicks", "clicks", "out_clicks", false)), "clicks"))
                .contains("stable_repartition_clicks_repartition-repartition");
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"join", "leftJoin"})
    @DisplayName("adding a pipeline above keeps the topic and store names of a foreign-key join")
    void foreignKeyJoinPipelineAddedAbove(String joinType) {
        assertStableWhenPipelineAddedAbove(
                foreignKeyJoin("join_pages", "pages", "other_customers", "out_pages", joinType, false),
                foreignKeyJoin("join_clicks", "clicks", "customers", "out_clicks", joinType, false));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"join", "leftJoin"})
    @DisplayName("adding a peek before a foreign-key join keeps its topic and store names")
    void foreignKeyJoinPeekAdded(String joinType) {
        assertStableWhenPeekAdded(
                foreignKeyJoin("join_clicks", "clicks", "customers", "out_clicks", joinType, false),
                foreignKeyJoin("join_clicks", "clicks", "customers", "out_clicks", joinType, true));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"join", "leftJoin"})
    @DisplayName("a foreign-key join without a store gets no result store, and the toTable before it a store named after the operation")
    void foreignKeyJoinResultStore(String joinType) {
        // Kafka Streams builds the result store only when a later step reads the table, and the store of the input
        // table always, because the join reads it
        assertThat(namesOf(description(JOIN_STREAMS + foreignKeyJoin("join_clicks", "clicks", "customers", "out_clicks", joinType, false)), "clicks"))
                .contains("stable_join_clicks_toTable")
                .doesNotContain("stable_join_clicks_" + joinType);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"join", "leftJoin"})
    @DisplayName("name: on a foreign-key join step gives its topics and subscription store their 1.x names again")
    void foreignKeyJoinNamedAsInOneDotX(String joinType) {
        // 1.x named the join after its step (stable_step2), with _001 for the second pipeline with a store at that step
        final var joinClicks = withStepName(foreignKeyJoin("join_clicks", "clicks", "customers", "out_clicks", joinType, false), joinType, "step2");
        final var joinPages = withStepName(foreignKeyJoin("join_pages", "pages", "other_customers", "out_pages", joinType, false), joinType, "step2_001");
        final var description = description(JOIN_STREAMS + joinClicks + joinPages);
        assertThat(namesOf(description, "clicks"))
                .contains("stable_step2-subscription-registration-topic",
                        "stable_step2-subscription-response-topic",
                        "stable_step2-subscription-store");
        assertThat(namesOf(description, "pages"))
                .contains("stable_step2_001-subscription-registration-topic",
                        "stable_step2_001-subscription-response-topic",
                        "stable_step2_001-subscription-store");
    }

    @Test
    @DisplayName("name: on a stream-table join step gives its repartition topic its 1.x name again")
    void streamTableJoinNamedAsInOneDotX() {
        final var joinClicks = withStepName(streamTableJoin("join_clicks", "clicks", "accounts", "out_clicks", false), "join", "step2");
        final var joinPages = withStepName(streamTableJoin("join_pages", "pages", "other_accounts", "out_pages", false), "join", "step2_001");
        final var description = description(JOIN_STREAMS + joinClicks + joinPages);
        assertThat(namesOf(description, "clicks")).contains("stable_step2-repartition");
        assertThat(namesOf(description, "pages")).contains("stable_step2_001-repartition");
    }

    @Test
    @DisplayName("adding a pipeline above keeps the repartition topic of a stream-table join")
    void streamTableJoinPipelineAddedAbove() {
        assertStableWhenPipelineAddedAbove(
                streamTableJoin("join_pages", "pages", "other_accounts", "out_pages", false),
                streamTableJoin("join_clicks", "clicks", "accounts", "out_clicks", false));
    }

    @Test
    @DisplayName("adding a peek before a stream-table join keeps its repartition topic")
    void streamTableJoinPeekAdded() {
        assertStableWhenPeekAdded(
                streamTableJoin("join_clicks", "clicks", "accounts", "out_clicks", false),
                streamTableJoin("join_clicks", "clicks", "accounts", "out_clicks", true));
    }

    @Test
    @DisplayName("adding a pipeline above keeps the topic of a repartition")
    void repartitionPipelineAddedAbove() {
        assertStableWhenPipelineAddedAbove(
                repartition("repartition_pages", "pages", "out_pages", false),
                repartition("repartition_clicks", "clicks", "out_clicks", false));
    }

    @Test
    @DisplayName("adding a peek before a repartition keeps its topic")
    void repartitionPeekAdded() {
        assertStableWhenPeekAdded(
                repartition("repartition_clicks", "clicks", "out_clicks", false),
                repartition("repartition_clicks", "clicks", "out_clicks", true));
    }

    @Test
    @DisplayName("tables with a store and global tables keep their topic as store name when a pipeline is added above")
    void tablesAreNamedAfterTheirTopic() {
        final var definition = """
                streams:
                  clicks:
                    topic: clicks
                    keyType: string
                    valueType: string
                  pages:
                    topic: pages
                    keyType: string
                    valueType: string
                  out_clicks:
                    topic: out_clicks
                    keyType: string
                    valueType: string
                  out_pages:
                    topic: out_pages
                    keyType: string
                    valueType: string
                tables:
                  customers:
                    topic: customers
                    keyType: string
                    valueType: string
                    store:
                      type: keyValue
                  other_customers:
                    topic: other_customers
                    keyType: string
                    valueType: string
                globalTables:
                  regions:
                    topic: regions
                    keyType: string
                    valueType: string
                pipelines:
                """;
        final var joinPages = """
                  join_pages:
                    from: pages
                    via:
                      - type: join
                        table: other_customers
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                      - type: groupByKey
                      - type: count
                      - type: toStream
                      - type: mapValues
                        mapper:
                          resultType: string
                          expression: str(value)
                    to: out_pages
                """;
        final var joinClicks = """
                  join_clicks:
                    from: clicks
                    via:
                      - type: join
                        table: customers
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                      - type: join
                        globalTable: regions
                        mapper:
                          resultType: string
                          expression: value
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                    to: out_clicks
                """;

        assertThat(storeNamesOf(description(definition + joinClicks))).contains("customers", "regions");
        final var withPipelineAbove = storeNamesOf(description(definition + joinPages + joinClicks));
        // A table without a store gets a store with a generated name from Kafka Streams, rebuilt from its topic
        assertThat(withPipelineAbove)
                .contains("customers", "regions")
                .anyMatch(name -> name.matches("other_customers-STATE-STORE-\\d{10}"));
    }

    @Test
    @DisplayName("Two definitions that make the same operation name fail with the names of both definitions")
    void sameOperationNameInTwoDefinitions() {
        // The namespace and the pipeline are joined with "_", so the steps of both are named a_b_c_<type>, such as a_b_c_count
        final var first = definition("a", STREAMS + COUNT_CLICKS.replace("count_clicks:", "b_c:"));
        final var second = definition("a_b", STREAMS + COUNT_PAGES.replace("count_pages:", "c:"));
        final var definitions = new LinkedHashMap<String, TopologyDefinition>();
        definitions.put("a", first);
        definitions.put("a_b", second);

        try (final var generator = new TopologyGenerator(APPLICATION_ID)) {
            assertThatThrownBy(() -> generator.create(TestStreamsBuilder.create(), definitions))
                    .isInstanceOf(TopologyException.class)
                    .hasMessageMatching(".*Operation name \"a_b_c_\\w+\" is used in definition \"a\" and in definition \"a_b\"\\..*");
        }
    }

    private static TopologyDefinition definition(String namespace, String yaml) {
        return new TopologyDefinitionParser(namespace)
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), namespace));
    }

    private static final String LOG_SINK = """
                forEach:
                  code: log.info("key={}", key)
            """;

    /**
     * Pipelines that declare the store that 1.x generated, with its 1.x name. Users pin the names of their 1.x
     * stores this way to keep their state.
     */
    static Stream<Arguments> storesPinnedToOneDotXNames() {
        return Stream.of(
                Arguments.of("count", """
                          count_clicks:
                            from: clicks
                            via:
                              - type: groupByKey
                              - type: count
                                store:
                                  name: KSTREAM-AGGREGATE-STATE-STORE-0000000001
                                  type: keyValue
                              - type: toStream
                        """ + LOG_SINK, List.of("KSTREAM-AGGREGATE-STATE-STORE-0000000001")),
                Arguments.of("count in time windows", """
                          count_clicks:
                            from: clicks
                            via:
                              - type: groupByKey
                              - type: windowByTime
                                windowType: tumbling
                                duration: 1m
                                grace: 10s
                              - type: count
                                store:
                                  name: KSTREAM-AGGREGATE-STATE-STORE-0000000002
                                  type: window
                                  windowSize: 1m
                                  retention: 70s
                              - type: toStream
                        """ + LOG_SINK, List.of("KSTREAM-AGGREGATE-STATE-STORE-0000000002")),
                Arguments.of("count in session windows", """
                          count_clicks:
                            from: clicks
                            via:
                              - type: groupByKey
                              - type: windowBySession
                                inactivityGap: 1m
                                grace: 10s
                              - type: count
                                store:
                                  name: KSTREAM-AGGREGATE-STATE-STORE-0000000002
                                  type: session
                                  retention: 70s
                              - type: toStream
                        """ + LOG_SINK, List.of("KSTREAM-AGGREGATE-STATE-STORE-0000000002")),
                Arguments.of("reduce", """
                          reduce_clicks:
                            from: clicks
                            via:
                              - type: groupByKey
                              - type: reduce
                                reducer:
                                  resultType: string
                                  expression: value1 + value2
                                store:
                                  name: KSTREAM-REDUCE-STATE-STORE-0000000002
                                  type: keyValue
                              - type: toStream
                        """ + LOG_SINK, List.of("KSTREAM-REDUCE-STATE-STORE-0000000002")),
                Arguments.of("aggregate", """
                          aggregate_clicks:
                            from: clicks
                            via:
                              - type: groupByKey
                              - type: aggregate
                                initializer:
                                  resultType: string
                                  expression: '""'
                                aggregator:
                                  resultType: string
                                  expression: aggregatedValue + value
                                store:
                                  name: KSTREAM-AGGREGATE-STATE-STORE-0000000002
                                  type: keyValue
                              - type: toStream
                        """ + LOG_SINK, List.of("KSTREAM-AGGREGATE-STATE-STORE-0000000002")),
                Arguments.of("toTable", """
                          table_clicks:
                            from: clicks
                            via:
                              - type: toTable
                                store:
                                  name: KSTREAM-TOTABLE-STATE-STORE-0000000001
                                  type: keyValue
                              - type: toStream
                        """ + LOG_SINK, List.of("KSTREAM-TOTABLE-STATE-STORE-0000000001")),
                Arguments.of("foreign-key join result store", """
                          join_clicks:
                            from: clicks
                            via:
                              - type: toTable
                                store:
                                  name: KSTREAM-TOTABLE-STATE-STORE-0000000001
                                  type: keyValue
                              - type: join
                                name: step2
                                table: customers
                                foreignKeyExtractor:
                                  resultType: string
                                  expression: value
                                valueJoiner:
                                  resultType: string
                                  expression: str(value1) + str(value2)
                                store:
                                  name: KTABLE-FK-JOIN-OUTPUT-STATE-STORE-0000000012
                                  type: keyValue
                              - type: toStream
                        """ + LOG_SINK, List.of("KTABLE-FK-JOIN-OUTPUT-STATE-STORE-0000000012", "stable_step2-subscription-store")),
                Arguments.of("left stream-stream join", streamJoinWithStores("leftJoin"),
                        List.of("join_this", "join_other", "join_this-left-shared-join-store")),
                Arguments.of("outer stream-stream join", streamJoinWithStores("outerJoin"),
                        List.of("join_this", "join_other", "join_this-outer-shared-join-store")));
    }

    private static String streamJoinWithStores(String joinType) {
        return streamJoin("join_clicks", "clicks", "views", "out_clicks", joinType, false)
                .replaceFirst("(thisStore:\n)( +)", "$1$2name: join_this\n$2")
                .replaceFirst("(otherStore:\n)( +)", "$1$2name: join_other\n$2");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("storesPinnedToOneDotXNames")
    @DisplayName("a store that 1.x generated can be declared in YAML with its 1.x name")
    void storePinnedToOneDotXName(String operation, String pipeline, List<String> storeNames) {
        assertThat(storeNamesOf(description(JOIN_STREAMS + pipeline))).containsAll(storeNames);
    }

    @Test
    @DisplayName("a table under tables: with a store is named after its topic, not its store name, as in 1.x")
    void tableWithStoreIsNamedAfterItsTopic() {
        // TableDefinitionParser renames the store to the topic, so 1.x never generated a name for it
        final var definition = """
                streams:
                  clicks:
                    topic: clicks
                    keyType: string
                    valueType: string
                tables:
                  customers:
                    topic: customers
                    keyType: string
                    valueType: string
                    store:
                      name: customer_store
                      type: keyValue
                pipelines:
                  join_clicks:
                    from: clicks
                    via:
                      - type: join
                        table: customers
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                """ + LOG_SINK;
        assertThat(storeNamesOf(description(definition))).contains("customers").doesNotContain("customer_store");
    }

    /** Sets {@code name:} on the step of the given type in a pipeline made by the helpers above. */
    private static String withStepName(String pipeline, String type, String name) {
        final var step = "      - type: " + type + "\n";
        assertThat(pipeline).containsOnlyOnce(step);
        return pipeline.replace(step, step + "        name: " + name + "\n");
    }

    /** The names of all stores of a topology, global stores included. */
    private static Set<String> storeNamesOf(TopologyDescription description) {
        final var names = new TreeSet<String>();
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (node instanceof TopologyDescription.Processor processor) names.addAll(processor.stores());
        }));
        description.globalStores().forEach(store -> names.addAll(store.processor().stores()));
        return names;
    }

    /** The names of the pipeline that reads {@code clicks} don't change when {@code above} is added before it, and are not generated by Kafka Streams. */
    private static void assertStableWhenPipelineAddedAbove(String above, String pipeline) {
        final var before = namesOf(description(JOIN_STREAMS + pipeline), "clicks");
        assertNotGenerated(before);
        assertThat(namesOf(description(JOIN_STREAMS + above + pipeline), "clicks")).isEqualTo(before);
    }

    /**
     * Every table, toTable and foreign-key join has a store, and the other stateful steps have none: a key change
     * before a count and a stream-table join, so Kafka Streams repartitions their input.
     */
    private static final String ALL_TABLES_WITH_STORE = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: string
              pages:
                topic: pages
                keyType: string
                valueType: string
              click_counts:
                topic: click_counts
                keyType: string
                valueType: long
              out_clicks:
                topic: out_clicks
                keyType: string
                valueType: string
              out_pages:
                topic: out_pages
                keyType: string
                valueType: string
            tables:
              customers:
                topic: customers
                keyType: string
                valueType: string
                store:
                  type: keyValue
            pipelines:
              count_clicks:
                from: clicks
                via:
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: value
                  - type: groupByKey
                  - type: count
                  - type: toStream
                to: click_counts
              join_clicks:
                from: clicks
                via:
                  - type: toTable
                    store:
                      type: keyValue
                  - type: join
                    table: customers
                    foreignKeyExtractor:
                      resultType: string
                      expression: value
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                    store:
                      type: keyValue
                  - type: toStream
                to: out_clicks
              join_pages:
                from: pages
                via:
                  - type: transformKey
                    mapper:
                      resultType: string
                      expression: value
                  - type: join
                    table: customers
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                to: out_pages
            """;

    @ParameterizedTest
    @ValueSource(strings = {StreamsConfig.OPTIMIZE, StreamsConfig.NO_OPTIMIZATION})
    @DisplayName("with a store on every table, toTable and foreign-key join, Kafka Streams names nothing, as the docs promise for ensure.explicit.internal.resource.naming")
    void buildsWithExplicitInternalResourceNaming(String optimization) {
        // As the runner builds it, without the allow-list of TestStreamsBuilder
        final var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, optimization);
        props.put(StreamsConfig.ENSURE_EXPLICIT_INTERNAL_RESOURCE_NAMING_CONFIG, true);
        final var streamsBuilder = new StreamsBuilder(new TopologyConfig(new StreamsConfig(props)));

        try (final var generator = new TopologyGenerator(APPLICATION_ID, optimization, PythonContextConfig.builder().build())) {
            assertThatCode(() -> generator.create(streamsBuilder, Map.of("definition", parse(ALL_TABLES_WITH_STORE))))
                    .doesNotThrowAnyException();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"join", "leftJoin", "outerJoin"})
    @DisplayName("a stream joined with itself keeps one join store with topology.optimization all, so the schema id header step does not add a store")
    void selfJoinKeepsOneStoreWithOptimization(String joinType) {
        final var selfJoin = """
                  self:
                    from: clicks
                    via:
                      - type: %s
                        stream: clicks
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                        timeDifference: 1m
                        grace: 0s
                        thisStore:
                          type: window
                          windowSize: 2m
                          retention: 2m
                          retainDuplicates: true
                        otherStore:
                          type: window
                          windowSize: 2m
                          retention: 2m
                          retainDuplicates: true
                    to: out_clicks
                """.formatted(joinType);
        final var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
        final var streamsBuilder = new StreamsBuilder(new TopologyConfig(new StreamsConfig(props)));

        try (final var generator = new TopologyGenerator(APPLICATION_ID, StreamsConfig.OPTIMIZE, PythonContextConfig.builder().build())) {
            final var topology = generator.create(streamsBuilder, Map.of("definition", parse(JOIN_STREAMS + selfJoin)));
            assertThat(storeNamesOf(topology.describe())).singleElement().asString().endsWith("_self_" + joinType + "_this");
        }
    }

    /** The names of the pipeline that reads {@code clicks} don't change when a {@code peek} is added, and are not generated by Kafka Streams. */
    private static void assertStableWhenPeekAdded(String pipeline, String withPeek) {
        final var before = namesOf(description(JOIN_STREAMS + pipeline), "clicks");
        assertNotGenerated(before);
        assertThat(namesOf(description(JOIN_STREAMS + withPeek), "clicks")).isEqualTo(before);
    }

    private static void assertNotGenerated(Set<String> names) {
        assertThat(List.copyOf(names)).noneMatch(name -> name.startsWith("KSTREAM-") || name.startsWith("KTABLE-"));
    }

    /**
     * The store names and topics of the sub-topologies that read the given input topic, followed through the internal
     * topics they write to. Changelog topics are named after their stores, so the store names cover them.
     */
    private static Set<String> namesOf(TopologyDescription description, String inputTopic) {
        final var names = new TreeSet<String>();
        final var topics = new TreeSet<>(Set.of(inputTopic));
        var added = true;
        while (added) {
            added = false;
            for (final var subtopology : description.subtopologies()) {
                final var reads = subtopology.nodes().stream()
                        .filter(TopologyDescription.Source.class::isInstance)
                        .anyMatch(node -> ((TopologyDescription.Source) node).topicSet().stream().anyMatch(topics::contains));
                if (!reads) continue;
                for (final var node : subtopology.nodes()) {
                    if (node instanceof TopologyDescription.Processor processor) names.addAll(processor.stores());
                    if (node instanceof TopologyDescription.Source source) names.addAll(source.topicSet());
                    if (node instanceof TopologyDescription.Sink sink && sink.topic() != null) {
                        names.add(sink.topic());
                        added |= topics.add(sink.topic());
                    }
                }
            }
        }
        return names;
    }
}
