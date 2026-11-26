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
import io.axual.ksml.type.UserType;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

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
        final var binaryNotation = new BinaryNotation(new NotationContext(new DataObjectFlattener(), new DataTypeFlattener()), null);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, binaryNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, binaryNotation);
    }

    @Test
    @DisplayName("adding a pipeline above keeps the store names of a pipeline (the ticket's repro)")
    void pipelineAddedAbove() throws Exception {
        assertThat(namesOf(describe(STREAMS + COUNT_PAGES + COUNT_CLICKS), "clicks"))
                .isEqualTo(namesOf(describe(STREAMS + COUNT_CLICKS), "clicks"));
    }

    @Test
    @DisplayName("removing a pipeline keeps the store names of the other pipelines")
    void pipelineRemoved() throws Exception {
        final var before = describe(STREAMS + COUNT_PAGES + COUNT_VIEWS + COUNT_CLICKS);
        final var after = describe(STREAMS + COUNT_PAGES + COUNT_CLICKS);

        assertThat(namesOf(after, "pages")).isEqualTo(namesOf(before, "pages"));
        assertThat(namesOf(after, "clicks")).isEqualTo(namesOf(before, "clicks"));
    }

    @Test
    @DisplayName("reordering pipelines keeps their store names")
    void pipelinesReordered() throws Exception {
        final var before = describe(STREAMS + COUNT_PAGES + COUNT_CLICKS);
        final var after = describe(STREAMS + COUNT_CLICKS + COUNT_PAGES);

        assertThat(namesOf(after, "pages")).isEqualTo(namesOf(before, "pages"));
        assertThat(namesOf(after, "clicks")).isEqualTo(namesOf(before, "clicks"));
    }

    @Test
    @DisplayName("adding a peek at the start of a pipeline keeps its store names")
    void peekAdded() throws Exception {
        assertThat(namesOf(describe(STREAMS + COUNT_CLICKS_WITH_PEEK), "clicks"))
                .isEqualTo(namesOf(describe(STREAMS + COUNT_CLICKS), "clicks"));
    }

    @Test
    @DisplayName("a second count in a pipeline gets the name of the first with the suffix _2")
    void secondCountInPipeline() throws Exception {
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

        assertThat(namesOf(describe(twoCounts), "clicks"))
                .contains("stable_count_clicks_count", "stable_count_clicks_count_2")
                .noneMatch(name -> name.startsWith("KSTREAM-") || name.startsWith("KTABLE-"));
    }

    private static TopologyDescription describe(String yaml) throws Exception {
        final var definition = new TopologyDefinitionParser("stable")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "stable"));
        try (final var generator = new TopologyGenerator("stable.app")) {
            return generator.create(new StreamsBuilder(), Map.of("definition", definition)).describe();
        }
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
