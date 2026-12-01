package io.axual.ksml.docs;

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
import io.axual.ksml.data.notation.Notation;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.notation.MockNotation;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.testutil.TestStreamsBuilder;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.TopologyDescription;
import org.graalvm.home.Version;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Builds every example and docs definition and checks that no store or topic has a name that Kafka Streams made up
 * ({@code KSTREAM-...}, {@code KTABLE-...}). Such a name moves when a pipeline is added, and the state with it. The
 * test builder also fails the build on any unnamed store, changelog or repartition topic. The definitions have Python
 * functions, so it needs GraalVM.
 */
@EnabledIf(value = "onGraalVM", disabledReason = "This test needs GraalVM to run")
class ExampleDefinitionsNamingTest {
    private static final List<String> SCHEMA_NOTATIONS = List.of("avro", "confluent_avro", "apicurio_avro", "protobuf",
            "apicurio_protobuf", "jsonschema", "confluent_jsonschema", "apicurio_jsonschema", "csv", "xml", "soap");
    // "avro:SensorData" becomes "avro", also inside a type like "list(tuple(string,avro:SensorData))"
    private static final Pattern SCHEMA_NAME = Pattern.compile("\\b(" + String.join("|", SCHEMA_NOTATIONS) + "):\\w++(?!\\()");
    // "avro:windowed(SensorKey)" becomes "avro:windowed(string)"
    private static final Pattern WINDOWED_SCHEMA_NAME = Pattern.compile("\\b(" + String.join("|", SCHEMA_NOTATIONS) + "):windowed\\(\\w+\\)");

    // A pipeline without its streams, which the introduction shows on its own
    private static final List<String> NOT_BUILDABLE = List.of(
            "ksml/src/test/resources/docs-examples/introduction/example-pipeline-definition.yaml");

    static boolean onGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeAll
    static void registerNotations() {
        final var context = new NotationContext(new DataObjectFlattener(), new DataTypeFlattener());
        final var json = new JsonNotation(context);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(context, json::serde));
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, json);
        // Names do not depend on schemas, so a stand-in without schema files is enough
        SCHEMA_NOTATIONS.forEach(name -> ExecutionContext.INSTANCE.notationLibrary()
                .register(name, new MockNotation(name, Notation.SchemaUsage.SCHEMA_OPTIONAL, ".x", (_, _, _) -> null) {
                    @Override
                    public Serde<Object> serde(DataType type, boolean isKey) {
                        return json.serde(type, isKey);
                    }
                }));
    }

    static Stream<Path> definitions() throws IOException, URISyntaxException {
        final var root = projectRoot();
        final var result = Stream.<Path>builder();
        for (final var dir : List.of("examples", "docs", "ksml/src/test/resources/docs-examples", "ksml-integration-tests/src/test/resources/docs-examples")) {
            try (var files = Files.walk(root.resolve(dir))) {
                files.filter(path -> path.toString().endsWith(".yaml"))
                        .filter(path -> !isRunnerConfig(path))
                        .filter(path -> !path.getFileName().toString().equals("kowl-ui-config.yaml"))
                        // Build output of the examples module
                        .filter(path -> !path.startsWith(root.resolve("examples/target")))
                        .filter(path -> NOT_BUILDABLE.stream().noneMatch(file -> path.equals(root.resolve(file))))
                        .map(root::relativize)
                        .forEach(result);
            }
        }
        return result.build().sorted();
    }

    // A runner config has the definitions under a top-level ksml: key, a definition never has one
    private static boolean isRunnerConfig(Path path) {
        return YAMLObjectMapper.INSTANCE.readValue(path.toFile(), JsonNode.class).has("ksml");
    }

    // ksml-docs-test/target/test-classes -> ksml-docs-test/target -> ksml-docs-test -> project root
    private static Path projectRoot() throws URISyntaxException {
        final var testClasses = ExampleDefinitionsNamingTest.class.getResource("/");
        if (testClasses == null) {
            throw new IllegalStateException("Test classes directory not found");
        }
        return Paths.get(testClasses.toURI()).getParent().getParent().getParent();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("definitions")
    void storesAndTopicsHaveNoGeneratedKafkaStreamsName(Path file) throws Exception {
        final var path = projectRoot().resolve(file);
        final var withoutSchemas = SCHEMA_NAME.matcher(Files.readString(path)).replaceAll("$1");
        final var yaml = WINDOWED_SCHEMA_NAME.matcher(withoutSchemas).replaceAll("$1:windowed(string)");
        final var definition = new TopologyDefinitionParser("test")
                .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class), "test"));
        // Python modules sit next to the definition that imports them
        final var python = PythonContextConfig.builder().modulePath(path.getParent().toString()).build();
        try (final var generator = new TopologyGenerator("test.app", null, python)) {
            final var description = generator.create(TestStreamsBuilder.create(), Map.of("definition", definition)).describe();
            assertThat(storesAndTopics(description)).noneMatch(name -> name.startsWith("KSTREAM-") || name.startsWith("KTABLE-"));
        }
    }

    private static List<String> storesAndTopics(TopologyDescription description) {
        final var result = new ArrayList<String>();
        for (final var subtopology : description.subtopologies()) {
            for (final var node : subtopology.nodes()) {
                if (node instanceof TopologyDescription.Processor processor) result.addAll(processor.stores());
                if (node instanceof TopologyDescription.Source source && source.topicSet() != null) result.addAll(source.topicSet());
                if (node instanceof TopologyDescription.Sink sink && sink.topic() != null) result.add(sink.topic());
            }
        }
        for (final var globalStore : description.globalStores()) {
            result.addAll(globalStore.processor().stores());
            result.addAll(globalStore.source().topicSet());
        }
        return result;
    }
}
