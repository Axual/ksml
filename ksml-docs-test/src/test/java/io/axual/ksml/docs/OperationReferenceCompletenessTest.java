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

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that the operation reference covers every operation type of the language spec, with all its parameters, so
 * that a new operation or parameter can not be added without the docs.
 */
class OperationReferenceCompletenessTest {
    private static final String SPEC = "docs/ksml-language-spec.json";
    private static final String REFERENCE = "docs/reference/operation-reference.md";
    // "### `flatMap`"
    private static final Pattern SECTION = Pattern.compile("(?m)^### `(\\w+)`$");
    // "| `mapValue` | [`mapValues`](#mapvalues) |" in the table of aliases
    private static final Pattern ALIAS = Pattern.compile("(?m)^\\| `(\\w+)` \\| \\[`(\\w+)`]\\(#\\w+\\) \\|$");
    // "KSML supports 37 operations"
    private static final Pattern COUNT = Pattern.compile("KSML supports (\\d+) operations");
    // "| [flatMap](#flatmap) | ..." in the overview table
    private static final Pattern OVERVIEW_ROW = Pattern.compile("(?m)^\\| \\[(\\w+)]\\(#\\w+\\) \\|");
    // "| `store`   | Object | ..." in a table of parameters
    private static final Pattern PARAMETER = Pattern.compile("(?m)^\\| *`(\\w+)`");
    // Every operation in "via" has these, they are described once, in the table of common parameters
    private static final Set<String> COMMON_PARAMETERS = Set.of("type", "name");
    private static final String COMMON_PARAMETERS_HEADING = "### Common parameters";
    // The folders of base_path of pymdownx.snippets in mkdocs.yml that have the examples of this page
    private static final List<String> EXAMPLE_FOLDERS = List.of("ksml/src/test/resources", "ksml-integration-tests/src/test/resources");
    // --8<-- "docs-examples/reference/operations/merge-example-processor.yaml:24:25", the last line number can be empty
    private static final Pattern SNIPPET = Pattern.compile("(?m)^--8<-- \"(.+):(\\d+):(\\d*)\"$");
    // These end a pipeline, so the spec has no operation type for them, only a definition by name
    private static final Map<String, String> SINKS = Map.of(
            "branch", "BranchDefinitionWithPipeline",
            "print", "PrintOperation",
            "to", "ToTopicDefinition",
            "toTopicNameExtractor", "ToTopicNameExtractorDefinition");
    // Has a section, but is no operation type or definition in the spec: forEach is described as a function
    private static final Set<String> PIPELINE_PARTS = Set.of("forEach");

    private static Set<String> operationTypes;
    private static Map<String, Set<String>> parameters;
    private static String reference;

    @BeforeAll
    static void readSpecAndReference() throws IOException, URISyntaxException {
        final var root = projectRoot();
        final var defs = new ObjectMapper().readTree(Files.readString(root.resolve(SPEC))).get("$defs");
        operationTypes = new TreeSet<>();
        parameters = new TreeMap<>();
        for (final var entry : defs.properties()) {
            // Function definitions have a type too, but their names do not contain "Operation"
            if (!entry.getKey().contains("Operation")) continue;
            final var properties = entry.getValue().path("properties");
            // One operation type can have several definitions, for example one per window type
            final var names = new HashSet<String>();
            properties.properties().forEach(property -> names.add(property.getKey()));
            properties.path("type").path("enum").forEach(value -> {
                operationTypes.add(value.asString());
                parameters.computeIfAbsent(value.asString(), _ -> new TreeSet<>()).addAll(names);
            });
        }
        SINKS.forEach((operation, definition) -> {
            final var names = new TreeSet<String>();
            defs.path(definition).path("properties").properties().forEach(property -> names.add(property.getKey()));
            assertThat(names).as("the language spec has a definition %s", definition).isNotEmpty();
            parameters.put(operation, names);
        });
        reference = Files.readString(root.resolve(REFERENCE));
    }

    @Test
    @DisplayName("the language spec has operation types, so the test reads the right part of it")
    void specHasOperationTypes() {
        assertThat(operationTypes).contains("filter", "toTable", "windowByTime");
    }

    @Test
    @DisplayName("every operation type of the language spec has a section in the operation reference, or is an alias")
    void everyOperationTypeIsDocumented() {
        final var documented = new TreeSet<String>();
        documented.addAll(sections());
        documented.addAll(aliases(1));
        assertThat(operationTypes).allSatisfy(type -> assertThat(documented)
                .as("operation type '%s' has no section in %s and is not in its table of aliases", type, REFERENCE)
                .contains(type));
    }

    @Test
    @DisplayName("every alias points to an operation that has a section")
    void everyAliasPointsToASection() {
        assertThat(aliases(1)).isNotEmpty();
        assertThat(sections()).containsAll(aliases(2));
    }

    @Test
    @DisplayName("the number of operations in the overview matches the number of sections")
    void operationCountMatchesSections() {
        final var matcher = COUNT.matcher(reference);
        assertThat(matcher.find()).as("the overview of %s names the number of operations", REFERENCE).isTrue();
        assertThat(Integer.parseInt(matcher.group(1))).isEqualTo(sections().size());
    }

    @Test
    @DisplayName("the section of an operation has every parameter of the language spec, and no other")
    void everyParameterIsDocumented() {
        final var wrong = new TreeSet<String>();
        for (final var section : reference.split("(?m)^(?=##?# )")) {
            final var title = SECTION.matcher(section);
            if (!title.lookingAt()) continue;
            final var documented = new HashSet<String>();
            PARAMETER.matcher(section).results().forEach(match -> documented.add(match.group(1)));
            final var specified = parameters.getOrDefault(title.group(1), Set.of());
            specified.stream()
                    .filter(name -> !COMMON_PARAMETERS.contains(name))
                    .filter(name -> !documented.contains(name))
                    .forEach(name -> wrong.add(title.group(1) + "." + name + " is not in the docs"));
            if (specified.isEmpty()) continue;
            documented.stream()
                    .filter(name -> !specified.contains(name))
                    .forEach(name -> wrong.add(title.group(1) + "." + name + " is not in the language spec"));
        }
        assertThat(wrong).as("parameters in %s that differ from the language spec", REFERENCE).isEmpty();
    }

    @Test
    @DisplayName("the common parameters are described once, for all operations")
    void commonParametersAreDocumented() {
        final var start = reference.indexOf(COMMON_PARAMETERS_HEADING);
        assertThat(start).as("%s has a section '%s'", REFERENCE, COMMON_PARAMETERS_HEADING).isNotNegative();
        // The section ends at the next "## " or "### " heading
        final var next = Pattern.compile("(?m)^##?# ").matcher(reference);
        final var end = next.find(start + COMMON_PARAMETERS_HEADING.length()) ? next.start() : reference.length();
        final var section = reference.substring(start, end);
        final var documented = new HashSet<String>();
        PARAMETER.matcher(section).results().forEach(match -> documented.add(match.group(1)));
        assertThat(documented).containsAll(COMMON_PARAMETERS);
    }

    @Test
    @DisplayName("every example in a section shows the operation of that section")
    void everyExampleShowsItsOperation() throws IOException, URISyntaxException {
        final var root = projectRoot();
        final var wrong = new TreeSet<String>();
        for (final var section : reference.split("(?m)^(?=##?# )")) {
            final var title = SECTION.matcher(section);
            if (!title.lookingAt()) continue;
            // "- type: count", or "to:" for the parts of a pipeline, so that a comment does not count
            final var operation = Pattern.compile("(?m)^\\s*(- )?(type: %1$s\\b|%1$s:)".formatted(title.group(1)));
            for (final var snippet : SNIPPET.matcher(section).results().toList()) {
                final var file = EXAMPLE_FOLDERS.stream()
                        .map(folder -> root.resolve(folder).resolve(snippet.group(1)))
                        .filter(Files::exists)
                        .findFirst();
                if (file.isEmpty()) {
                    wrong.add(title.group(1) + ": file not found: " + snippet.group());
                    continue;
                }
                final var lines = Files.readAllLines(file.get());
                final var from = Integer.parseInt(snippet.group(2));
                final var to = snippet.group(3).isEmpty() ? lines.size() : Math.min(Integer.parseInt(snippet.group(3)), lines.size());
                final var shown = String.join("\n", lines.subList(Math.min(from - 1, to), to));
                if (!operation.matcher(shown).find()) wrong.add(title.group(1) + ": " + snippet.group());
            }
        }
        assertThat(wrong).as("examples that do not show the operation of their section").isEmpty();
    }

    @Test
    @DisplayName("every section is an operation of the language spec")
    void everySectionIsInTheSpec() {
        final var known = new TreeSet<>(operationTypes);
        known.addAll(SINKS.keySet());
        known.addAll(PIPELINE_PARTS);
        assertThat(known).as("operations in the language spec").containsAll(sections());
    }

    @Test
    @DisplayName("every section has a row in the overview table")
    void everySectionIsInTheOverview() {
        final var rows = new TreeSet<String>();
        OVERVIEW_ROW.matcher(reference).results().forEach(match -> rows.add(match.group(1)));
        assertThat(rows).isEqualTo(sections());
    }

    private static Set<String> sections() {
        final var result = new TreeSet<String>();
        SECTION.matcher(reference).results().forEach(match -> result.add(match.group(1)));
        return result;
    }

    private static Set<String> aliases(int group) {
        final var result = new TreeSet<String>();
        ALIAS.matcher(reference).results().forEach(match -> result.add(match.group(group)));
        return result;
    }

    private static Path projectRoot() throws URISyntaxException {
        final var testClasses = OperationReferenceCompletenessTest.class.getResource("/");
        if (testClasses == null) {
            throw new IllegalStateException("Test classes directory not found");
        }
        return Paths.get(testClasses.toURI()).getParent().getParent().getParent();
    }
}
