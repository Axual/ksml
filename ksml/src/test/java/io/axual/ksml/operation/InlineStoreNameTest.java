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
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.testutil.TestStreamsBuilder;
import io.axual.ksml.type.UserType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A store declared with options but without a name takes the name of its operation (AXPD-12452, task 2.3a). */
class InlineStoreNameTest {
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
              click_counts:
                topic: click_counts
                keyType: string
                valueType: long
              page_counts:
                topic: page_counts
                keyType: string
                valueType: long
            """;

    private static final String COUNT_CLICKS = """
              count_clicks:
                from: clicks
                via:
                  - type: groupByKey
                  - type: count
                    store:
                      type: keyValue
                      caching: false
                  - type: toStream
                to: click_counts
            """;

    private static final String COUNT_PAGES = """
              count_pages:
                from: pages
                via:
                  - type: groupByKey
                  - type: count
                    store:
                      type: keyValue
                      persistent: false
                  - type: toStream
                to: page_counts
            """;

    @BeforeAll
    static void registerNotations() {
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    @Test
    @DisplayName("a store without a name takes the name of its operation")
    void namedAfterOperation() throws Exception {
        assertThat(describe(STREAMS + "pipelines:\n" + COUNT_CLICKS))
                .contains("Processor: stable_count_clicks_count (stores: [stable_count_clicks_count])");
    }

    @Test
    @DisplayName("the name doesn't change when a pipeline with an unnamed store at the same step is added above")
    void pipelineAddedAbove() throws Exception {
        assertThat(describe(STREAMS + "pipelines:\n" + COUNT_PAGES + COUNT_CLICKS))
                .contains("Processor: stable_count_clicks_count (stores: [stable_count_clicks_count])")
                .contains("Processor: stable_count_pages_count (stores: [stable_count_pages_count])");
    }

    @Test
    @DisplayName("the name doesn't change when a peek is added before the operation")
    void peekAdded() throws Exception {
        assertThat(describe(STREAMS + """
                pipelines:
                  count_clicks:
                    from: clicks
                    via:
                      - type: peek
                        forEach:
                          code: log.info("click - key={}", key)
                      - type: groupByKey
                      - type: count
                        store:
                          type: keyValue
                          caching: false
                      - type: toStream
                    to: click_counts
                """))
                .contains("(stores: [stable_count_clicks_count])");
    }

    @Test
    @DisplayName("a store without a name takes the step's name:")
    void namedAfterStepName() throws Exception {
        assertThat(describe(STREAMS + """
                pipelines:
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                        name: clicks_per_user
                        store:
                          type: keyValue
                          caching: false
                      - type: toStream
                    to: click_counts
                """))
                .contains("Processor: stable_clicks_per_user (stores: [stable_clicks_per_user])");
    }

    @Test
    @DisplayName("a store name in the definition still wins")
    void explicitStoreName() throws Exception {
        assertThat(describe(STREAMS + """
                pipelines:
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                        store:
                          name: click_counts_store
                          type: keyValue
                      - type: toStream
                    to: click_counts
                """))
                .contains("(stores: [click_counts_store])");
    }

    @Test
    @DisplayName("a store under stores: with the generated name fails instead of being shared")
    void collidesWithDeclaredStore() {
        final var yaml = STREAMS + """
                stores:
                  stable_count_clicks_count:
                    type: keyValue
                    keyType: string
                    valueType: long
                pipelines:
                """ + COUNT_CLICKS;

        assertThatThrownBy(() -> describe(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_count_clicks_count");
    }

    private static String describe(String yaml) throws Exception {
        final var definition = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "stable"));
        try (final var generator = new TopologyGenerator("stable.app")) {
            return generator.create(TestStreamsBuilder.create(), Map.of("definition", definition)).describe().toString();
        }
    }
}
