package io.axual.ksml;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.ImmutableMap;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.type.UserType;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyConfig;
import org.apache.kafka.streams.TopologyDescription;
import org.graalvm.home.Version;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.TreeSet;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@Slf4j
class TopologyGeneratorBasicTest {
    private final StreamsBuilder streamsBuilder = new StreamsBuilder();

    @BeforeAll
    static void beforeAll() {
        log.debug("Registering test notations");
        final var jsonNotation = new JsonNotation();
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
    }

    @ParameterizedTest
    @EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
    @ValueSource(ints = {1, 2, 3, 4, 5})
    void parseAndCheckOuput(int nr) throws Exception {
        final var jsonNotation = new JsonNotation();
        ExecutionContext.INSTANCE.notationLibrary().register(BinaryNotation.NOTATION_NAME, new BinaryNotation(jsonNotation::serde));
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);

        final var uri = ClassLoader.getSystemResource("pipelines/" + nr + "-demo.yaml").toURI();
        final var path = Paths.get(uri);
        final var definition = YAMLObjectMapper.INSTANCE.readValue(Files.readString(path), JsonNode.class);
        final var definitions = ImmutableMap.of("definition",
                new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(definition, "test")));
        final var topologyGenerator = new TopologyGenerator("some.app.id");
        final var topology = topologyGenerator.create(streamsBuilder, definitions);
        final TopologyDescription description = topology.describe();
        log.info("{}", description);

        URI referenceURI = ClassLoader.getSystemResource("reference/" + nr + "-reference.txt").toURI();
        // Get the reference and clean the newlines
        String reference = cleanDescription(Files.readString(Paths.get(referenceURI)));

        assertThat(cleanDescription(description.toString()), is(reference));
    }

    @Test
    @EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
    @DisplayName("repartition without options keeps the generated topic name")
    void repartitionWithoutOptionsKeepsGeneratedName() throws Exception {
        final var uri = ClassLoader.getSystemResource("pipelines/test-repartition-no-options.yaml").toURI();
        final var definition = YAMLObjectMapper.INSTANCE.readValue(Files.readString(Paths.get(uri)), JsonNode.class);
        final var definitions = ImmutableMap.of("definition",
                new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(definition, "test")));
        final var description = new TopologyGenerator("some.app.id").create(streamsBuilder, definitions).describe().toString();

        assertThat(description.contains("KSTREAM-REPARTITION-0000000001-repartition"), is(true));
    }

    @ParameterizedTest
    @EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
    @ValueSource(strings = {"join", "leftJoin", "outerJoin"})
    @DisplayName("a stream joined with itself keeps one join store with topology.optimization all")
    void selfJoinKeepsOneStoreWithOptimization(String joinType) throws Exception {
        final var yaml = """
                streams:
                  clicks:
                    topic: clicks
                    keyType: string
                    valueType: string
                  out_clicks:
                    topic: out_clicks
                    keyType: string
                    valueType: string
                pipelines:
                  self:
                    from: clicks
                    via:
                      - type: %s
                        stream: clicks
                        valueJoiner:
                          resultType: string
                          expression: str(value1) + str(value2)
                        timeDifference: 1m
                        grace: 0s
                        thisStore:
                          name: self_this
                          type: window
                          windowSize: 2m
                          retention: 2m
                          retainDuplicates: true
                        otherStore:
                          name: self_other
                          type: window
                          windowSize: 2m
                          retention: 2m
                          retainDuplicates: true
                    to: out_clicks
                """.formatted(joinType);
        final var definition = YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class);
        final var definitions = ImmutableMap.of("definition",
                new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(definition, "test")));
        final var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "some.app.id");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.TOPOLOGY_OPTIMIZATION_CONFIG, StreamsConfig.OPTIMIZE);
        final var builder = new StreamsBuilder(new TopologyConfig(new StreamsConfig(props)));
        final var description = new TopologyGenerator("some.app.id", StreamsConfig.OPTIMIZE, null)
                .create(builder, definitions).describe();

        final var stores = new TreeSet<String>();
        description.subtopologies().forEach(subtopology -> subtopology.nodes().forEach(node -> {
            if (node instanceof TopologyDescription.Processor processor) stores.addAll(processor.stores());
        }));
        assertThat(stores.size(), is(1));
    }

    /**
     * Evaluates the condition for the test above.
     */
    static boolean isRunningOnGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @ParameterizedTest
    @CsvSource({"foo,foo",
            "foo@2ee39e73,foo",
            "some text thing@2ee39e73 and some more,some text thing and some more",
            "some foo@2ee39e73 and some bar@3ab456dc also,some foo and some bar also",
            "leave short@123 alone,leave short@123 alone"
    })
    void cleanDescriptionTest(String input, String expected) {
        log.info("input='{}',expected='{}'", input, expected);
        assertThat(cleanDescription(input), is(expected));
    }

    @Test
    @DisplayName("cleanDescription also fixes line endings")
    void cleanDescriptionTestLineEnd() {
        assertThat(cleanDescription("fix\r\nnewlines"), is("fix\nnewlines"));
    }

    /**
     * Clean a description string by removing all object references ("@abcd1234") and fixing Windows line endings.
     */
    private String cleanDescription(String description) {
        return description
                .replaceAll("@[a-fA-F-0-9]{5,}", "")
                .replaceAll("\r\n", "\n")
                .trim();
    }
}
