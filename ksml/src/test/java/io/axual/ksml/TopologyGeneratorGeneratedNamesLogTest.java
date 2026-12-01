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

import io.axual.ksml.testutil.LogCapture;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.axual.ksml.testutil.TopologyTestUtil.describe;
import static io.axual.ksml.testutil.TopologyTestUtil.parse;
import static io.axual.ksml.testutil.TopologyTestUtil.registerBinaryNotation;
import static org.assertj.core.api.Assertions.assertThat;

/** KSML logs the store and topic names it generates, with their pipeline and step, so users can see and pin them (AXPD-12452). */
class TopologyGeneratorGeneratedNamesLogTest {
    private static final String HEADER = "Generated store and topic names. To keep them when you change the definition, set the name: after the arrow on the step (changelog topic: stable.app-<store>-changelog):";
    private static final String NUMBERED_WARNING = "These steps have a generated name with a number, because an earlier step of the same type in the pipeline has no name:."
            + " Adding or removing a step of that type before them moves their stores and topics, and the data with them."
            + " Set the name: after the arrow on these steps, and on the earlier steps of the same type in the list above:";

    private static final String STREAMS = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: string
              views:
                topic: views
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

    // Two counts without a name in one pipeline: the second one gets the number _2
    private static final String TWO_COUNTS = """
              count_clicks:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream
                  - type: groupBy
                    mapper:
                      resultType: string
                      expression: key
                  - type: count
                  - type: toStream
                to: counts
            """;

    @BeforeAll
    static void registerNotations() {
        registerBinaryNotation();
    }

    @Test
    @DisplayName("a count without a store logs its store with the pipeline and step")
    void countWithoutStore() throws Exception {
        final var log = logOf(STREAMS + """
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                      - type: toStream
                    to: counts
                """);
        assertThat(log).contains(HEADER + "\n  pipeline \"count_clicks\", step2 (count): store stable_count_clicks_count -> name: count_clicks_count\n")
                .doesNotContain(NUMBERED_WARNING);
    }

    @Test
    @DisplayName("a second count without a name in the pipeline is also logged at WARN, because its name follows the order of the counts")
    void secondCountWarns() throws Exception {
        final var log = logOf(STREAMS + TWO_COUNTS);
        assertThat(log).contains(NUMBERED_WARNING + "\n  pipeline \"count_clicks\", step5 (count): store stable_count_clicks_count_2 -> name: count_clicks_count_2\n");
    }

    @Test
    @DisplayName("a second count is not logged at WARN when the first one has a name:, because it then has no number")
    void secondCountAfterNamedCount() throws Exception {
        final var log = logOf(STREAMS + TWO_COUNTS.replaceFirst("- type: count", "- type: count\n        name: clicks_per_user"));
        assertThat(log).contains("\n  pipeline \"count_clicks\", step5 (count): store stable_count_clicks_count -> name: count_clicks_count\n")
                .doesNotContain(NUMBERED_WARNING);
    }

    @Test
    @DisplayName("a second count is not logged at WARN when its store has a name, because its stores and topics keep their names")
    void secondCountWithNamedStore() throws Exception {
        final var log = logOf(STREAMS + TWO_COUNTS.replace("""
                      - type: count
                      - type: toStream
                    to: counts
                """, """
                      - type: count
                        store:
                          name: page_counts
                          type: keyValue
                      - type: toStream
                    to: counts
                """));
        assertThat(log).contains(HEADER + "\n  pipeline \"count_clicks\", step2 (count): store stable_count_clicks_count -> name: count_clicks_count\n")
                .doesNotContain(NUMBERED_WARNING);
    }

    @Test
    @DisplayName("a groupBy logs its repartition topic with the application id")
    void groupByRepartitionTopic() throws Exception {
        final var log = logOf(STREAMS + """
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupBy
                        mapper:
                          resultType: string
                          expression: value
                      - type: count
                      - type: toStream
                    to: counts
                """);
        assertThat(log).contains(HEADER
                + "\n  pipeline \"count_clicks\", step1 (groupBy): topic stable.app-stable_count_clicks_groupBy-repartition -> name: count_clicks_groupBy"
                + "\n  pipeline \"count_clicks\", step2 (count): store stable_count_clicks_count -> name: count_clicks_count\n");
    }

    @Test
    @DisplayName("a foreign-key join logs its stores and its subscription and response topics")
    void foreignKeyJoin() throws Exception {
        final var log = logOf(STREAMS + """
                  enrich:
                    from: clicks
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
                """);
        assertThat(log).contains(HEADER
                + "\n  pipeline \"enrich\", step1 (toTable): store stable_enrich_toTable -> name: enrich_toTable"
                + "\n  pipeline \"enrich\", step2 (join): stores stable_enrich_join, stable_enrich_join-subscription-store;"
                + " topics stable.app-stable_enrich_join-subscription-registration-topic, stable.app-stable_enrich_join-subscription-response-topic -> name: enrich_join\n");
    }

    @Test
    @DisplayName("an outer stream-stream join logs its stores without a name and the shared store")
    void streamJoinStoresWithoutName() throws Exception {
        final var log = logOf(STREAMS + """
                  joins:
                    from: clicks
                    via:
                      - type: outerJoin
                        stream: views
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
                    to: out
                """);
        assertThat(log).contains(HEADER + "\n  pipeline \"joins\", step1 (outerJoin): stores stable_joins_outerJoin_other,"
                + " stable_joins_outerJoin_this, stable_joins_outerJoin_this-outer-shared-join-store -> name: joins_outerJoin\n");
    }

    @Test
    @DisplayName("the name: that the log shows keeps the store and topic names of the step")
    void loggedNameKeepsNames() throws Exception {
        final var yaml = STREAMS + """
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupBy
                        name: count_clicks_groupBy
                        mapper:
                          resultType: string
                          expression: value
                      - type: count
                        name: count_clicks_count
                      - type: toStream
                    to: counts
                """;
        assertThat(describe(yaml)).contains("stores: [stable_count_clicks_count]", "stable_count_clicks_groupBy-repartition");
        assertThat(logOf(yaml)).doesNotContain("Generated store and topic names");
    }

    @Test
    @DisplayName("named steps and stores are not logged as generated")
    void namedStepsAndStores() throws Exception {
        final var log = logOf(STREAMS + """
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                        name: clicks_per_user
                      - type: toStream
                    to: counts
                  count_views:
                    from: views
                    via:
                      - type: groupByKey
                      - type: count
                        store:
                          name: view_counts
                          type: keyValue
                      - type: toStream
                    to: counts
                """);
        assertThat(log).doesNotContain("Generated store and topic names");
    }

    private static String logOf(String yaml) throws Exception {
        final var definition = parse(yaml);
        return LogCapture.stderrOf(() -> {
            try (final var generator = new TopologyGenerator("stable.app")) {
                generator.create(TestStreamsBuilder.create(), Map.of("definition", definition));
            }
        }).replace("\r\n", "\n");
    }
}
