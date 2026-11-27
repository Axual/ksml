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
import io.axual.ksml.data.mapper.DataObjectFlattener;
import io.axual.ksml.data.mapper.DataTypeFlattener;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.StreamsBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** count and reduce without a store get a store named after the operation (AXPD-12452, task 2.4). aggregate requires a store. */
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
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    @Test
    @DisplayName("count in tumbling, sliding and session windows")
    void windowedCount() throws Exception {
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
    void reduceAndGroupedTable() throws Exception {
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

    private static String describe(String yaml) throws Exception {
        final var definition = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "stable"));
        try (final var generator = new TopologyGenerator("stable.app")) {
            return generator.create(new StreamsBuilder(), Map.of("definition", definition)).describe().toString();
        }
    }
}
