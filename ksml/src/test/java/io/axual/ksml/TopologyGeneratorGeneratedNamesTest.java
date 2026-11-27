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
import io.axual.ksml.generator.GeneratedNames;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.testutil.TestStreamsBuilder;
import io.axual.ksml.type.UserType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** The generator keeps the generated names with their longest internal topic, for the name length check (AXPD-12452, design D7). */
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
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    @Test
    @DisplayName("a count, a foreign-key join and a stream-table join are kept with their pipeline, step and longest internal topic")
    void generatedNamesWithLongestTopic() throws Exception {
        final var names = generatedNames(DEFINITION);
        assertThat(names)
                .extracting(GeneratedNames.Operation::pipeline, GeneratedNames.Operation::step, GeneratedNames.Operation::type,
                        operation -> operation.longestTopic("stable.app"))
                .containsExactly(
                        // A store's changelog topic
                        tuple("pipeline \"count_clicks\"", "step2", "count", "stable.app-stable_count_clicks_count-changelog"),
                        tuple("pipeline \"enrich_orders\"", "step1", "toTable", "stable.app-stable_enrich_orders_toTable-changelog"),
                        // The longest suffix of Kafka Streams
                        tuple("pipeline \"enrich_orders\"", "step2", "join", "stable.app-stable_enrich_orders_join-subscription-registration-topic"),
                        // A topic without a store
                        tuple("pipeline \"enrich_views\"", "step2", "join", "stable.app-stable_enrich_views_join-repartition"));
    }

    private static List<GeneratedNames.Operation> generatedNames(String yaml) throws Exception {
        final var definition = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "stable"));
        try (final var generator = new TopologyGenerator("stable.app")) {
            generator.create(TestStreamsBuilder.create(), Map.of("definition", definition));
            return generator.generatedNames();
        }
    }
}
