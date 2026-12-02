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

import io.axual.ksml.exception.TopologyException;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** KSML logs the store and topic names it generates, with their pipeline and step, so users can see and pin them (AXPD-12452). */
class TopologyGeneratorGeneratedNamesLogTest {
    private static final String HEADER = "Generated store and topic names. To keep them when you change the definition, set the name: after the arrow on the step (changelog topic: stable.app-<store>-changelog):";
    private static final String NUMBERED_ERROR = "These steps of the same type in a pipeline have no name:, so their stores and topics are named by their order."
            + " Adding or removing one of them would move the data of the others without an error, so set name: on them."
            + " The name: after the arrow keeps the current names. If you added or removed such a step since the last start, the names moved:"
            + " give the other steps the name: they had at the last start instead (see the startup log of that start), and a new step a new name:";
    private static final String BRANCH_ERROR = "These steps in a branch have no name:, so their stores and topics are named by the position of the branch."
            + " Adding or removing a branch before them would move their data to another branch without an error, so set name: on them."
            + " The name: after the arrow keeps the current names. If you added or removed a branch since the last start, the names moved:"
            + " give the steps the name: they had at the last start instead (see the startup log of that start), and the steps of a new branch a new name:";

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

    // A count in each of two branches, with the given fields after "type: count". Without name: their names have the
    // position of the branch
    private static final String COUNTS_IN_BRANCHES = """
              count_clicks:
                from: clicks
                branch:
                  - if:
                      expression: key == 'a'
                    via:
                      - type: groupByKey
                      - type: count%s
                      - type: toStream
                    to: counts
                  - via:
                      - type: groupByKey
                      - type: count%s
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
                .doesNotContain(NUMBERED_ERROR);
    }

    @Test
    @DisplayName("a second count without a name in the pipeline fails with both counts, because its name follows the order of the counts")
    void secondCountFails() {
        assertThatThrownBy(() -> logOf(STREAMS + TWO_COUNTS))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining(NUMBERED_ERROR
                        + "\n  pipeline \"count_clicks\", step2 (count): store stable_count_clicks_count -> name: count_clicks_count"
                        + "\n  pipeline \"count_clicks\", step5 (count): store stable_count_clicks_count_2 -> name: count_clicks_count_2");
    }

    @Test
    @DisplayName("the name: that the error shows on the second count makes the definition start, with the same names")
    void errorNameKeepsNames() throws Exception {
        final var yaml = STREAMS + TWO_COUNTS.replace("""
                      - type: count
                      - type: toStream
                    to: counts
                """, """
                      - type: count
                        name: count_clicks_count_2
                      - type: toStream
                    to: counts
                """);
        assertThat(describe(yaml)).contains("stores: [stable_count_clicks_count]", "stores: [stable_count_clicks_count_2]");
        assertThat(logOf(yaml)).doesNotContain(NUMBERED_ERROR);
    }

    @Test
    @DisplayName("a second count doesn't fail when the first one has a name:, because it then has no number")
    void secondCountAfterNamedCount() throws Exception {
        final var log = logOf(STREAMS + TWO_COUNTS.replaceFirst("- type: count", "- type: count\n        name: clicks_per_user"));
        assertThat(log).contains("\n  pipeline \"count_clicks\", step5 (count): store stable_count_clicks_count -> name: count_clicks_count\n")
                .doesNotContain(NUMBERED_ERROR);
    }

    @Test
    @DisplayName("a second count doesn't fail when its store has a name, because its stores and topics keep their names")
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
                .doesNotContain(NUMBERED_ERROR);
    }

    // Two groupByKey steps without a name, the second count with name:. Only a groupByKey that repartitions has a topic
    private static final String TWO_GROUP_BY_KEYS = """
              count_clicks:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream%s
                  - type: groupByKey
                  - type: count
                    name: count_after_peek
                  - type: toStream
                to: counts
            """;

    @Test
    @DisplayName("a second groupByKey without a name doesn't fail when it doesn't repartition, because it has no topic")
    void secondGroupByKeyWithoutRepartition() throws Exception {
        final var log = logOf(STREAMS + TWO_GROUP_BY_KEYS.formatted(""));
        assertThat(log).doesNotContain(NUMBERED_ERROR).doesNotContain("groupByKey_2");
    }

    @Test
    @DisplayName("a step that changes the key before a second groupByKey without a name fails, because the groupByKey then repartitions")
    void keyChangeBeforeSecondGroupByKey() {
        final var yaml = STREAMS + TWO_GROUP_BY_KEYS.formatted(
                "\n      - type: selectKey\n        mapper:\n          resultType: string\n          expression: str(value)");
        assertThatThrownBy(() -> logOf(yaml))
                .isInstanceOf(TopologyException.class)
                .hasMessage("KSML topology error: " + NUMBERED_ERROR
                        + "\n  pipeline \"count_clicks\", step5 (groupByKey): topic stable.app-stable_count_clicks_groupByKey_2-repartition -> name: count_clicks_groupByKey_2");
    }

    @Test
    @DisplayName("a count without a name in a branch fails, because its name follows the position of the branch")
    void countInBranchFails() {
        assertThatThrownBy(() -> logOf(STREAMS + COUNTS_IN_BRANCHES.formatted("", "")))
                .isInstanceOf(TopologyException.class)
                .hasMessage("KSML topology error: " + BRANCH_ERROR
                        + "\n  pipeline \"count_clicks\" (branch1), step2 (count): store stable_count_clicks_branch1_count -> name: count_clicks_branch1_count"
                        + "\n  pipeline \"count_clicks\" (branch2), step2 (count): store stable_count_clicks_branch2_count -> name: count_clicks_branch2_count");
    }

    @Test
    @DisplayName("the name: that the error shows on the counts in branches makes the definition start, with the same names")
    void branchErrorNameKeepsNames() throws Exception {
        final var yaml = STREAMS + COUNTS_IN_BRANCHES.formatted(
                "\n            name: count_clicks_branch1_count",
                "\n            name: count_clicks_branch2_count");
        assertThat(describe(yaml)).contains("stores: [stable_count_clicks_branch1_count]", "stores: [stable_count_clicks_branch2_count]");
        assertThat(logOf(yaml)).doesNotContain(BRANCH_ERROR);
    }

    @Test
    @DisplayName("a count in a branch doesn't fail when its store has a name, because its stores and topics keep their names")
    void countInBranchWithNamedStore() throws Exception {
        final var yaml = STREAMS + COUNTS_IN_BRANCHES.formatted(
                "\n            store:\n              name: a_counts\n              type: keyValue",
                "\n            store:\n              name: other_counts\n              type: keyValue");
        assertThat(describe(yaml)).contains("stores: [a_counts]", "stores: [other_counts]");
        assertThat(logOf(yaml)).doesNotContain(BRANCH_ERROR);
    }

    @Test
    @DisplayName("a second count without a name in a branch is listed once, with the other count of its type")
    void secondCountInBranchListedOnce() {
        final var branchWithTwoCounts = STREAMS + """
                  count_clicks:
                    from: clicks
                    branch:
                      - via:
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
        assertThatThrownBy(() -> logOf(branchWithTwoCounts))
                .isInstanceOf(TopologyException.class)
                .hasMessage("KSML topology error: " + NUMBERED_ERROR
                        + "\n  pipeline \"count_clicks\" (branch1), step2 (count): store stable_count_clicks_branch1_count -> name: count_clicks_branch1_count"
                        + "\n  pipeline \"count_clicks\" (branch1), step5 (count): store stable_count_clicks_branch1_count_2 -> name: count_clicks_branch1_count_2"
                        + "\n" + BRANCH_ERROR
                        + "\n  pipeline \"count_clicks\" (branch1), step4 (groupBy): topic stable.app-stable_count_clicks_branch1_groupBy-repartition -> name: count_clicks_branch1_groupBy");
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
