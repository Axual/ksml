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

import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.testutil.LogCapture;
import io.axual.ksml.testutil.TestStreamsBuilder;
import io.axual.ksml.type.UserType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** KSML logs the store and topic names it generates, with their pipeline and step, so users can see and pin them (AXPD-12452). */
class TopologyGeneratorGeneratedNamesLogTest {
    private static final String HEADER = "Generated store and topic names (set name: on the step, or store.name, to keep them when the definition changes;"
            + " the changelog topic of a store is stable.app-<store>-changelog):";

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

    @BeforeAll
    static void registerNotations() {
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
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
        assertThat(log).contains(HEADER + "\n  pipeline \"count_clicks\", step2 (count): store stable_count_clicks_count\n");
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
                + "\n  pipeline \"count_clicks\", step1 (groupBy): topic stable.app-stable_count_clicks_groupBy-repartition"
                + "\n  pipeline \"count_clicks\", step2 (count): store stable_count_clicks_count\n");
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
                + "\n  pipeline \"enrich\", step1 (toTable): store stable_enrich_toTable"
                + "\n  pipeline \"enrich\", step2 (join): stores stable_enrich_join, stable_enrich_join-subscription-store;"
                + " topics stable.app-stable_enrich_join-subscription-registration-topic, stable.app-stable_enrich_join-subscription-response-topic\n");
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
                + " stable_joins_outerJoin_this, stable_joins_outerJoin_this-outer-shared-join-store\n");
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
        final var definition = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "stable"));
        return LogCapture.stderrOf(() -> {
            try (final var generator = new TopologyGenerator("stable.app")) {
                generator.create(TestStreamsBuilder.create(), Map.of("definition", definition));
            }
        }).replace("\r\n", "\n");
    }
}
