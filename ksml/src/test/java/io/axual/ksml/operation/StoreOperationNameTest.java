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
import io.axual.ksml.generator.TopologyDefinition;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Operations with a store and without "name:" are named after the pipeline and their type (AXPD-12452). */
class StoreOperationNameTest {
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

    private static final String COUNT_PAGES = """
              count_pages:
                from: pages
                via:
                  - type: groupByKey
                  - type: count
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
    @DisplayName("a count without name: is named after the namespace, the pipeline and the operation type")
    void namedAfterPipelineAndType() throws Exception {
        assertThat(countNames(parse(STREAMS + COUNT_CLICKS), "count_clicks")).containsExactly("stable_count_clicks_count");
    }

    @Test
    @DisplayName("the name doesn't change when a pipeline with a count at the same step is added above")
    void pipelineAddedAbove() throws Exception {
        final var definition = parse(STREAMS + COUNT_PAGES + COUNT_CLICKS);

        assertThat(countNames(definition, "count_clicks")).containsExactly("stable_count_clicks_count");
        assertThat(countNames(definition, "count_pages")).containsExactly("stable_count_pages_count");
    }

    @Test
    @DisplayName("the name doesn't change when a peek is added before the operation")
    void peekAdded() throws Exception {
        final var definition = parse(STREAMS + """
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
                """);

        assertThat(countNames(definition, "count_clicks")).containsExactly("stable_count_clicks_count");
    }

    @Test
    @DisplayName("a second operation of the same type in a pipeline gets the suffix _2")
    void secondOperationOfSameType() throws Exception {
        final var definition = parse(STREAMS + """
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
                """);

        assertThat(countNames(definition, "count_clicks")).containsExactly("stable_count_clicks_count", "stable_count_clicks_count_2");
    }

    @Test
    @DisplayName("an operation in a branch is named after the pipeline and the branch")
    void inBranch() throws Exception {
        final var definition = parse(STREAMS + """
                  count_clicks:
                    from: clicks
                    branch:
                      - if:
                          expression: key == 'a'
                        via:
                          - type: groupByKey
                          - type: count
                          - type: toStream
                        to: click_counts
                      - via:
                          - type: groupByKey
                          - type: count
                          - type: toStream
                        to: page_counts
                """);

        assertThat(describe(definition)).contains("Processor: stable_count_clicks_branch1_count ", "Processor: stable_count_clicks_branch2_count ");
    }

    @Test
    @DisplayName("an operation in a nested branch is named after every branch it is in")
    void inNestedBranch() throws Exception {
        final var description = describe(STREAMS + """
                  count_clicks:
                    from: clicks
                    branch:
                      - if:
                          expression: key.startswith('a')
                        branch:
                          - if:
                              expression: key == 'a1'
                            via:
                              - type: groupByKey
                              - type: count
                              - type: toStream
                            to: click_counts
                          - via:
                              - type: groupByKey
                              - type: count
                              - type: toStream
                            to: click_counts
                      - to: pages
                """);

        assertThat(description).contains(
                "Processor: stable_count_clicks_branch1_branch1_count ",
                "Processor: stable_count_clicks_branch1_branch2_count ");
    }

    @Test
    @DisplayName("a count added to an inner branch doesn't rename the count of the next inner branch")
    void countAddedInNestedBranch() throws Exception {
        final var description = describe(STREAMS + """
                  count_clicks:
                    from: clicks
                    branch:
                      - if:
                          expression: key.startswith('a')
                        branch:
                          - if:
                              expression: key == 'a1'
                            via:
                              - type: groupByKey
                              - type: count
                              - type: toStream
                              - type: groupByKey
                              - type: count
                              - type: toStream
                            to: click_counts
                          - via:
                              - type: groupByKey
                              - type: count
                              - type: toStream
                            to: click_counts
                      - to: pages
                """);

        assertThat(description).contains(
                "Processor: stable_count_clicks_branch1_branch1_count ",
                "Processor: stable_count_clicks_branch1_branch1_count_2 ",
                "Processor: stable_count_clicks_branch1_branch2_count ");
    }

    @Test
    @DisplayName("a filter, filterNot and mapValues without a store are named after their step, like a peek")
    void statelessOperationsNamedAfterStep() throws Exception {
        final var description = describe(STREAMS + """
                  count_clicks:
                    from: clicks
                    via:
                      - type: filter
                        if:
                          expression: key != 'x'
                      - type: filterNot
                        if:
                          expression: key == 'y'
                      - type: mapValues
                        mapper:
                          expression: value.upper()
                          resultType: string
                    to: pages
                """);

        assertThat(description).contains(
                "Processor: stable_pipelines_count_clicks_via_step1_filter ",
                "Processor: stable_pipelines_count_clicks_via_step2_filterNot ",
                "Processor: stable_pipelines_count_clicks_via_step3_transformValue ");
    }

    @Test
    @DisplayName("a filter without a store added before a table filter with a store doesn't rename that store")
    void statelessFilterAddedBeforeTableFilter() throws Exception {
        final var description = describe("""
                tables:
                  products:
                    topic: products
                    keyType: string
                    valueType: string
                streams:
                  active_products:
                    topic: active_products
                    keyType: string
                    valueType: string
                pipelines:
                  active:
                    from: products
                    via:
                      - type: filter
                        if:
                          expression: value != ''
                      - type: filter
                        if:
                          expression: value != 'inactive'
                        store:
                          type: keyValue
                      - type: toStream
                    to: active_products
                """);

        assertThat(description).contains(
                "Processor: stable_pipelines_active_via_step1_filter ",
                "Processor: stable_active_filter (stores: [stable_active_filter])");
    }

    @Test
    @DisplayName("an operation with name: keeps that name")
    void explicitName() throws Exception {
        final var definition = parse(STREAMS + """
                  count_clicks:
                    from: clicks
                    via:
                      - type: groupByKey
                      - type: count
                        name: clicks_per_user
                      - type: toStream
                    to: click_counts
                """);

        assertThat(countNames(definition, "count_clicks")).containsExactly("stable_clicks_per_user");
    }

    @Test
    @DisplayName("a name: equal to a generated name defined before it fails instead of renaming the generated one")
    void explicitNameBeforeGeneratedName() {
        final var yaml = STREAMS + """
                  count_pages:
                    from: pages
                    via:
                      - type: groupByKey
                      - type: count
                        name: count_clicks_count
                      - type: toStream
                    to: page_counts
                """ + COUNT_CLICKS;

        assertThatThrownBy(() -> parse(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_count_clicks_count");
    }

    @Test
    @DisplayName("a name: equal to a generated name defined after it fails instead of being renamed")
    void explicitNameAfterGeneratedName() {
        final var yaml = STREAMS + COUNT_CLICKS + """
                  count_pages:
                    from: pages
                    via:
                      - type: groupByKey
                      - type: count
                        name: count_clicks_count
                      - type: toStream
                    to: page_counts
                """;

        assertThatThrownBy(() -> parse(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_count_clicks_count");
    }

    @Test
    @DisplayName("two operations with a store and the same name: fail instead of the second getting a suffix")
    void sameExplicitName() {
        final var yaml = STREAMS + countWithName("count_clicks", "clicks", "click_counts", "clicks_per_user")
                + countWithName("count_pages", "pages", "page_counts", "clicks_per_user");

        assertThatThrownBy(() -> parse(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_clicks_per_user");
    }

    @Test
    @DisplayName("a name: of an operation with a store that a stateless operation took before fails")
    void explicitNameTakenByStatelessOperation() {
        final var yaml = STREAMS + """
                  peek_clicks:
                    from: clicks
                    via:
                      - type: peek
                        name: clicks_per_user
                        forEach:
                          code: log.info("click - key={}", key)
                    to: pages
                """ + countWithName("count_clicks", "clicks", "click_counts", "clicks_per_user");

        assertThatThrownBy(() -> parse(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_clicks_per_user");
    }

    @Test
    @DisplayName("a stateless operation can't take the name: of an operation with a store defined before it")
    void statelessOperationTakesExplicitName() {
        final var yaml = STREAMS + countWithName("count_clicks", "clicks", "click_counts", "clicks_per_user") + """
                  peek_clicks:
                    from: clicks
                    via:
                      - type: peek
                        name: clicks_per_user
                        forEach:
                          code: log.info("click - key={}", key)
                    to: pages
                """;

        assertThatThrownBy(() -> parse(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_clicks_per_user");
    }

    @Test
    @DisplayName("a 1.x name with a suffix, written in full, is kept in any order")
    void explicitNameWithSuffix() throws Exception {
        final var definition = parse(STREAMS + countWithName("count_pages", "pages", "page_counts", "step2_001")
                + countWithName("count_clicks", "clicks", "click_counts", "step2"));

        assertThat(countNames(definition, "count_pages")).containsExactly("stable_step2_001");
        assertThat(countNames(definition, "count_clicks")).containsExactly("stable_step2");
    }

    @Test
    @DisplayName("two pipelines that generate the same name fail instead of one getting a suffix")
    void generatedNamesCollide() {
        final var yaml = STREAMS + """
                  count_clicks_branch1:
                    from: pages
                    via:
                      - type: groupByKey
                      - type: count
                      - type: toStream
                    to: page_counts
                  count_clicks:
                    from: clicks
                    branch:
                      - via:
                          - type: groupByKey
                          - type: count
                          - type: toStream
                        to: click_counts
                """;

        assertThatThrownBy(() -> parse(yaml))
                .rootCause()
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("stable_count_clicks_branch1_groupByKey");
    }

    private static TopologyDefinition parse(String yaml) throws Exception {
        return new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "stable"));
    }

    // Branch operations are built only into the topology
    private static String describe(String yaml) throws Exception {
        return describe(parse(yaml));
    }

    private static String describe(TopologyDefinition definition) throws Exception {
        try (final var generator = new TopologyGenerator("stable.app")) {
            return generator.create(TestStreamsBuilder.create(), Map.of("definition", definition)).describe().toString();
        }
    }

    private static String countWithName(String pipeline, String from, String to, String name) {
        return """
                  %s:
                    from: %s
                    via:
                      - type: groupByKey
                      - type: count
                        name: %s
                      - type: toStream
                    to: %s
                """.formatted(pipeline, from, name, to);
    }

    private static List<String> countNames(TopologyDefinition definition, String pipeline) {
        return definition.pipeline(pipeline).chain().stream()
                .filter(CountOperation.class::isInstance)
                .map(operation -> ((BaseOperation) operation).name)
                .toList();
    }
}
