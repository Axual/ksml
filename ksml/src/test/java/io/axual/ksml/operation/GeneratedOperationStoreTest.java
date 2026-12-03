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
import io.axual.ksml.definition.StateStoreDefinition;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.state.BuiltInDslStoreSuppliers;
import org.apache.kafka.streams.state.TimestampedKeyValueStoreWithHeaders;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.Map;
import java.util.Properties;

import static io.axual.ksml.testutil.TopologyTestUtil.describe;
import static io.axual.ksml.testutil.TopologyTestUtil.registerBinaryNotation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * count and reduce without a store get a store named after the operation (AXPD-12452), and so does the buffer of
 * suppress. aggregate requires a store. toTable and foreign-key joins without a store
 * get one only when the next step reads their table.
 */
class GeneratedOperationStoreTest {
    private static final String STREAMS = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: long
            tables:
              visits:
                topic: visits
                keyType: string
                valueType: long
            pipelines:
            """;

    @BeforeAll
    static void registerNotations() {
        registerBinaryNotation();
    }

    @Test
    @DisplayName("count in tumbling, sliding and session windows")
    void windowedCount() {
        assertThat(describe(STREAMS + """
                  tumbling_counts:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: windowByTime
                        windowType: tumbling
                        duration: 1m
                        grace: 10s
                      - type: count
                      - type: toStream
                    forEach:
                      code: log.info("tumbling - key={}", key)
                  sliding_counts:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: windowByTime
                        windowType: sliding
                        timeDifference: 1m
                        grace: 10s
                      - type: count
                      - type: toStream
                    forEach:
                      code: log.info("sliding - key={}", key)
                  session_counts:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: windowBySession
                        inactivityGap: 1m
                        grace: 10s
                      - type: count
                      - type: toStream
                    forEach:
                      code: log.info("session - key={}", key)
                """))
                .contains("Processor: stable_tumbling_counts_count (stores: [stable_tumbling_counts_count])")
                .contains("Processor: stable_sliding_counts_count (stores: [stable_sliding_counts_count])")
                .contains("Processor: stable_session_counts_count (stores: [stable_session_counts_count])");
    }

    @Test
    @DisplayName("reduce on a grouped stream, and count and reduce on a grouped table")
    void reduceAndGroupedTable() {
        assertThat(describe(STREAMS + """
                  sums:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: reduce
                        reducer:
                          expression: value1 + value2
                          resultType: long
                      - type: toStream
                    forEach:
                      code: log.info("sum - key={}", key)
                  users_per_region:
                    from: visits
                    via:
                      - type: groupBy
                        mapper:
                          expression: (key[0:2], value)
                          resultType: tuple(string, long)
                      - type: count
                      - type: toStream
                    forEach:
                      code: log.info("users - key={}", key)
                  visits_per_region:
                    from: visits
                    via:
                      - type: groupBy
                        mapper:
                          expression: (key[0:2], value)
                          resultType: tuple(string, long)
                      - type: reduce
                        adder:
                          expression: value1 + value2
                          resultType: long
                        subtractor:
                          expression: value1 - value2
                          resultType: long
                      - type: toStream
                    forEach:
                      code: log.info("visits - key={}", key)
                """))
                .contains("Processor: stable_sums_reduce (stores: [stable_sums_reduce])")
                .contains("Processor: stable_users_per_region_count (stores: [stable_users_per_region_count])")
                .contains("Processor: stable_visits_per_region_reduce (stores: [stable_visits_per_region_reduce])");
    }

    @Test
    @DisplayName("toTable and a foreign-key join without a store get no store when the next step doesn't read their table")
    void toTableAndForeignKeyJoinWithoutStore() {
        // A store would change the output of a filter on the table (parity finding F16)
        final var yaml = STREAMS + """
                  latest_clicks:
                    from: clicks
                    via:
                      - type: toTable
                      - type: filter
                        if:
                          expression: value > 0
                      - type: toStream
                    forEach:
                      code: log.info("latest - key={}", key)
                  joined_visits:
                    from: visits
                    via:
                      - type: join
                        table: visits
                        foreignKeyExtractor:
                          resultType: string
                          expression: key
                        valueJoiner:
                          resultType: long
                          expression: value1 + value2
                      - type: filter
                        if:
                          expression: value > 0
                      - type: toStream
                    forEach:
                      code: log.info("joined - key={}", key)
                """;
        assertThat(describe(yaml))
                .contains("Processor: stable_latest_clicks_toTable (stores: [])")
                .doesNotContain("KSTREAM-TOTABLE-STATE-STORE")
                .doesNotContain("KTABLE-FK-JOIN-OUTPUT-STATE-STORE");
        assertThat(stateStores(yaml)).doesNotContainKeys("stable_latest_clicks_toTable", "stable_joined_visits_join");
    }

    @Test
    @DisplayName("toTable and a foreign-key join without a store get a generated store when the next step reads their table")
    void toTableAndForeignKeyJoinReadByNextStep() {
        // Kafka Streams would build these stores anyway, with a name that moves when a pipeline is added
        final var stores = stateStores(STREAMS + """
                  latest_clicks:
                    from: clicks
                    via:
                      - type: toTable
                      - type: join
                        table: visits
                        foreignKeyExtractor:
                          resultType: string
                          expression: key
                        valueJoiner:
                          resultType: long
                          expression: value1 + value2
                      - type: leftJoin
                        table: visits
                        valueJoiner:
                          resultType: long
                          expression: value1
                      - type: toStream
                    forEach:
                      code: log.info("latest - key={}", key)
                """);
        assertThat(stores).containsKeys("stable_latest_clicks_toTable", "stable_latest_clicks_join");
        // Cached, like the store that Kafka Streams builds
        assertThat(stores.get("stable_latest_clicks_toTable").caching()).isNull();
        assertThat(stores.get("stable_latest_clicks_join").caching()).isNull();
    }

    @Test
    @DisplayName("toTable without a store fails when a later step, not the next one, reads its table")
    void toTableReadByLaterStepFails() {
        assertThatThrownBy(() -> describe(STREAMS + """
                  latest_clicks:
                    from: clicks
                    via:
                      - type: toTable
                      - type: filter
                        if:
                          expression: value > 0
                      - type: join
                        table: visits
                        valueJoiner:
                          resultType: long
                          expression: value1 + value2
                      - type: toStream
                    forEach:
                      code: log.info("latest - key={}", key)
                """))
                .hasMessageContaining("Add store: {type: keyValue} to each of them")
                .hasMessageMatching("(?s).*pipeline \"latest_clicks\", step1 \\(toTable\\): store KSTREAM-TOTABLE-STATE-STORE-\\d{10}.*")
                // The join reads the store too, but the store is listed once, at the step that made it
                .hasMessageNotContaining("(join): store KSTREAM-TOTABLE-STATE-STORE");
    }

    @Test
    @DisplayName("a foreign-key join without a store fails when another pipeline reads its table")
    void foreignKeyJoinReadByOtherPipelineFails() {
        assertThatThrownBy(() -> describe(STREAMS + """
                  joined_visits:
                    from: visits
                    via:
                      - type: join
                        table: visits
                        foreignKeyExtractor:
                          resultType: string
                          expression: key
                        valueJoiner:
                          resultType: long
                          expression: value1 + value2
                    as: joined_table
                  click_visits:
                    from: clicks
                    via:
                      - type: join
                        table: joined_table
                        valueJoiner:
                          resultType: long
                          expression: value1 + value2
                    forEach:
                      code: log.info("clicks - key={}", key)
                """))
                .hasMessageMatching("(?s).*pipeline \"joined_visits\", step1 \\(join\\): store KTABLE-FK-JOIN-OUTPUT-STATE-STORE-\\d{10}.*");
    }

    @Test
    @DisplayName("toTable without a store fails when other pipelines join the table saved with as:, as test-join-saved-table-left-outer.yaml did before")
    void toTableSavedWithAsReadByOtherPipelinesFails() {
        assertThatThrownBy(() -> describe(STREAMS + """
                  saved_clicks:
                    from: clicks
                    via:
                      - type: toTable
                    as: clicks_table
                  left_join_with_saved:
                    from: clicks
                    via:
                      - type: leftJoin
                        table: clicks_table
                        valueJoiner:
                          resultType: long
                          expression: value1
                    forEach:
                      code: log.info("left - key={}", key)
                  outer_join_with_saved:
                    from: visits
                    via:
                      - type: outerJoin
                        table: clicks_table
                        valueJoiner:
                          resultType: long
                          expression: value1
                      - type: toStream
                    forEach:
                      code: log.info("outer - key={}", key)
                """))
                .hasMessageContaining("Add store: {type: keyValue} to each of them")
                .hasMessageMatching("(?s).*pipeline \"saved_clicks\", step1 \\(toTable\\): store KSTREAM-TOTABLE-STATE-STORE-\\d{10}.*");
    }

    @Test
    @DisplayName("a store declared on toTable keeps its caching, so it can turn the cache on")
    void declaredToTableStoreKeepsItsCaching() {
        final var stores = stateStores(STREAMS + """
                  latest_clicks:
                    from: clicks
                    via:
                      - type: toTable
                        store:
                          name: latest_clicks_store
                          type: keyValue
                          caching: true
                      - type: toStream
                    forEach:
                      code: log.info("latest - key={}", key)
                """);
        assertThat(stores.get("latest_clicks_store").caching()).isTrue();
    }

    @Test
    @DisplayName("suppress names its buffer after the pipeline, so a step added before it doesn't move it")
    void suppress() {
        assertThat(describe(STREAMS + """
                  limited_visits:
                    from: visits
                    via:
                      - type: filter
                        if:
                          expression: value > 0
                      - type: suppress
                        until: timeLimit
                        duration: 10s
                      - type: toStream
                    forEach:
                      code: log.info("visits - key={}", key)
                """))
                .contains("Processor: stable_limited_visits_suppress (stores: [stable_limited_visits_suppress-store])");
    }

    @Test
    @DisplayName("name: on a suppress can pin the 1.x name of its buffer (migration guide)")
    void suppressPinnedTo1xName() {
        assertThat(describe(STREAMS + """
                  limited_visits:
                    from: visits
                    via:
                      - type: filter
                        if:
                          expression: value > 0
                      - type: suppress
                        name: pipelines_limited_visits_via_step2_suppress
                        until: timeLimit
                        duration: 10s
                      - type: toStream
                    forEach:
                      code: log.info("visits - key={}", key)
                """))
                .contains("(stores: [stable_pipelines_limited_visits_via_step2_suppress-store])");
    }

    @Test
    @DisplayName("an operation in a pipeline whose name Kafka doesn't allow fails with an error that names it")
    void pipelineWithInvalidName() {
        assertThatThrownBy(() -> describe(STREAMS + """
                  clicks per user:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                      - type: toStream
                    to: counts
                """))
                .rootCause()
                .hasMessageContaining("Operation name \"stable_clicks per user_groupByKey\" is not valid")
                .hasMessageContaining("Change the pipeline name, or set a valid name: on the step");
    }

    private static final String COUNTS = """
              counts:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream
                forEach:
                  code: log.info("count - key={}", key)
              windowed_counts:
                from: clicks
                via:
                  - type: groupByKey
                  - type: windowByTime
                    windowType: tumbling
                    duration: 1m
                    grace: 10s
                  - type: count
                  - type: toStream
                forEach:
                  code: log.info("windowed - key={}", key)
            """;

    @Test
    @DisplayName("Kafka Streams makes the store of a step without store persistent by default")
    void generatedStoresArePersistentByDefault() {
        final var stores = generatedStores(new Properties(), false);

        assertThat(stores.get("stable_counts_count").persistent()).isTrue();
        assertThat(stores.get("stable_windowed_counts_count").persistent()).isTrue();
    }

    @Test
    @DisplayName("the store of a step without store follows dsl.store.suppliers.class, as on main")
    void generatedStoresFollowDslStoreSuppliers() {
        final var config = new Properties();
        config.put(StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG, BuiltInDslStoreSuppliers.InMemoryDslStoreSuppliers.class);

        final var stores = generatedStores(config, false);

        assertThat(stores.get("stable_counts_count").persistent()).isFalse();
        assertThat(stores.get("stable_windowed_counts_count").persistent()).isFalse();
    }

    @Test
    @DisplayName("the store of a step without store follows dsl.store.format")
    void generatedStoresFollowDslStoreFormat() {
        final var config = new Properties();
        config.put(StreamsConfig.DSL_STORE_FORMAT_CONFIG, StreamsConfig.DSL_STORE_FORMAT_HEADERS);

        assertThat(generatedStores(config, true).get("stable_counts_count")).isInstanceOf(TimestampedKeyValueStoreWithHeaders.class);
        assertThat(generatedStores(new Properties(), false).get("stable_counts_count")).isNotInstanceOf(TimestampedKeyValueStoreWithHeaders.class);
    }

    // The stores of COUNTS as the test driver builds them with these Kafka Streams settings. The topology reads some
    // settings when it is built, and the driver the others when it starts
    private static Map<String, StateStore> generatedStores(Properties config, boolean headersStoreFormat) {
        final var definition = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(STREAMS + COUNTS, JsonNode.class), "stable"));
        try (final var generator = new TopologyGenerator("stable.app", null, null, headersStoreFormat);
             final var driver = new TopologyTestDriver(generator.create(TestStreamsBuilder.create(config), Map.of("definition", definition)), config)) {
            return Map.copyOf(driver.getAllStateStores());
        }
    }

    private static Map<String, StateStoreDefinition> stateStores(String yaml) {
        final var definition = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "stable"));
        try (final var generator = new TopologyGenerator("stable.app")) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition));
            return definition.stateStores();
        }
    }
}
