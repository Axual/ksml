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

import io.axual.ksml.generator.InternalTopics;
import io.axual.ksml.testutil.TestStreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.axual.ksml.testutil.TopologyTestUtil.parse;
import static io.axual.ksml.testutil.TopologyTestUtil.registerBinaryNotation;
import static org.assertj.core.api.Assertions.assertThat;

/** The generator keeps every internal topic with the step it belongs to, for the name length check of the runner (AXPD-12452). */
class TopologyGeneratorGeneratedNamesTest {
    private static final String DEFINITION = """
            streams:
              clicks:
                topic: clicks
                keyType: string
                valueType: string
              orders:
                topic: orders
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
              count_clicks:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
                  - type: toStream
                to: counts
              enrich_orders:
                from: orders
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
              enrich_views:
                from: views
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
                to: out
            """;

    @BeforeAll
    static void registerNotations() {
        registerBinaryNotation();
    }

    @Test
    @DisplayName("a count, a foreign-key join and a stream-table join are kept with their internal topics, pipeline and step")
    void internalTopicsWithPipelineAndStep() {
        assertThat(internalTopics(DEFINITION)).containsExactlyInAnyOrder(
                // A store's changelog topic
                new InternalTopics.Topic("stable.app-stable_count_clicks_count-changelog", "pipeline \"count_clicks\", step2 (count)"),
                new InternalTopics.Topic("stable.app-stable_enrich_orders_toTable-changelog", "pipeline \"enrich_orders\", step1 (toTable)"),
                // The topics and stores of a foreign-key join, with the longest suffix of Kafka Streams
                new InternalTopics.Topic("stable.app-stable_enrich_orders_join-changelog", "pipeline \"enrich_orders\", step2 (join)"),
                new InternalTopics.Topic("stable.app-stable_enrich_orders_join-subscription-store-changelog", "pipeline \"enrich_orders\", step2 (join)"),
                new InternalTopics.Topic("stable.app-stable_enrich_orders_join-subscription-registration-topic", "pipeline \"enrich_orders\", step2 (join)"),
                new InternalTopics.Topic("stable.app-stable_enrich_orders_join-subscription-response-topic", "pipeline \"enrich_orders\", step2 (join)"),
                // A topic without a store
                new InternalTopics.Topic("stable.app-stable_enrich_views_join-repartition", "pipeline \"enrich_views\", step2 (join)"),
                // Without optimization, the store that Kafka Streams adds to a joined table without a store has a changelog
                new InternalTopics.Topic("stable.app-customers-STATE-STORE-0000000000-changelog", "store \"customers-STATE-STORE-0000000000\""));
    }

    @Test
    @DisplayName("a user topic whose name starts with the name of an operation is not an internal topic (AXPD-12452)")
    void userTopicNamedLikeOperationIsLeftOut() {
        final var definition = """
                streams:
                  clicks:
                    topic: clicks
                    keyType: string
                    valueType: string
                  counts:
                    topic: stable_count_clicks_count-out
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
        assertThat(internalTopics(definition)).containsExactly(
                new InternalTopics.Topic("stable.app-stable_count_clicks_count-changelog", "pipeline \"count_clicks\", step2 (count)"));
    }

    @Test
    @DisplayName("stores without a changelog topic are left out: global tables, tables with logging: false and stores with logging: false")
    void storesWithoutChangelogAreLeftOut() {
        assertThat(internalTopics(WITHOUT_CHANGELOG, null)).containsExactlyInAnyOrder(
                // A declared table store with logging has a changelog when Kafka Streams doesn't reuse the topic
                new InternalTopics.Topic("stable.app-logged_customers-changelog", "store \"logged_customers\""),
                // So has the store that Kafka Streams adds to a joined table without a store
                new InternalTopics.Topic("stable.app-customers-STATE-STORE-0000000002-changelog", "store \"customers-STATE-STORE-0000000002\""),
                // Kafka Streams always logs the window stores of a stream-stream join, also with logging: false
                new InternalTopics.Topic("stable.app-this_store-changelog", "pipeline \"join_streams\", step1 (join)"),
                new InternalTopics.Topic("stable.app-other_store-changelog", "pipeline \"join_streams\", step1 (join)"));
    }

    @Test
    @DisplayName("with topology optimization, tables reuse their topic, so their stores have no changelog topic, also the generated store of a table without a store")
    void tablesReuseTheirTopicWithOptimization() {
        assertThat(internalTopics(WITHOUT_CHANGELOG, StreamsConfig.OPTIMIZE)).containsExactlyInAnyOrder(
                new InternalTopics.Topic("stable.app-this_store-changelog", "pipeline \"join_streams\", step1 (join)"),
                new InternalTopics.Topic("stable.app-other_store-changelog", "pipeline \"join_streams\", step1 (join)"));
    }

    private static final String WITHOUT_CHANGELOG = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: string
              payments:
                topic: payments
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
              logged_customers:
                topic: logged_customers
                keyType: string
                valueType: string
                store:
                  type: keyValue
                  logging: true
            globalTables:
              products:
                topic: products
                keyType: string
                valueType: string
                store:
                  type: keyValue
                  logging: true
            stores:
              this_store:
                type: window
                keyType: string
                valueType: string
                retainDuplicates: true
                windowSize: 2s
                retention: 3s
                logging: false
              other_store:
                type: window
                keyType: string
                valueType: string
                retainDuplicates: true
                windowSize: 2s
                retention: 3s
                logging: false
            pipelines:
              enrich_orders:
                from: orders
                via:
                  - type: join
                    table: customers
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                  - type: join
                    table: logged_customers
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                  - type: join
                    globalTable: products
                    mapper:
                      resultType: string
                      expression: value
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                to: out
              count_orders:
                from: orders
                via:
                  - type: groupByKey
                  - type: count
                    store:
                      type: keyValue
                      logging: false
                  - type: toStream
                to: counts
              join_streams:
                from: orders
                via:
                  - type: join
                    stream: payments
                    valueJoiner:
                      resultType: string
                      expression: str(value1) + str(value2)
                    timeDifference: 1s
                    grace: 1s
                    thisStore: this_store
                    otherStore: other_store
                to: out
            """;

    private static List<InternalTopics.Topic> internalTopics(String yaml) {
        return internalTopics(yaml, null);
    }

    private static List<InternalTopics.Topic> internalTopics(String yaml, String optimization) {
        final var definition = parse(yaml);
        try (final var generator = new TopologyGenerator("stable.app", optimization, null)) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition));
            return generator.internalTopics();
        }
    }
}
