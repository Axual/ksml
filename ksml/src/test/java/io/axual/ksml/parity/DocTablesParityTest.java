package io.axual.ksml.parity;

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

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that the Cases and Findings tables in {@code developerdocs/parity-tests.md} match the cases in the code.
 */
class DocTablesParityTest {
    private static final Path DOC = Paths.get("..", "developerdocs", "parity-tests.md");
    private static final Path CASES = Paths.get("src", "test", "java", "io", "axual", "ksml", "parity");
    // A case code and its title, which can be split over several string literals joined with +
    private static final Pattern CASE = Pattern.compile("\\(\\s*\"(C\\d+[a-z]?)\",\\s*((?:\"(?:[^\"\\\\]|\\\\.)*\"\\s*\\+?\\s*)+)");
    private static final Pattern LITERAL = Pattern.compile("\"((?:[^\"\\\\]|\\\\.)*)\"");

    @Test
    void casesTableMatchesTheCode() throws IOException {
        final var inDoc = new TreeMap<String, String>();
        final var row = Pattern.compile("(?m)^\\| (C\\d+[a-z]?) \\| `(\\w+)` \\| (.*) \\|$").matcher(Files.readString(DOC));
        while (row.find()) inDoc.put(row.group(1), row.group(2) + ": " + row.group(3));
        final var inCode = new TreeMap<String, String>();
        for (final var file : caseFiles()) {
            final var name = file.getFileName().toString().replace(".java", "");
            final var of = CASE.matcher(Files.readString(file));
            while (of.find()) {
                final var title = new StringBuilder();
                final var literal = LITERAL.matcher(of.group(2));
                while (literal.find()) title.append(literal.group(1).replace("\\\"", "\""));
                inCode.put(of.group(1), name + ": " + title);
            }
        }
        assertThat(inDoc).as("rows of the Cases table of %s", DOC).isEqualTo(inCode);
    }

    @Test
    void openFindingsWithACaseMatchTheMarkers() throws IOException {
        final var markers = new TreeSet<String>();
        for (final var file : caseFiles()) markers.addAll(find(Pattern.compile("knownDifference\\(\"(F\\d+)\""), Files.readString(file)));
        assertThat(find(Pattern.compile("(?m)^\\| (F\\d+) \\|[^|]*\\| (?:Open|On purpose[^|]*) \\| C\\d"), Files.readString(DOC)))
                .as("open or on purpose findings with a case in the Findings table of %s", DOC)
                .isEqualTo(markers);
    }

    private static List<Path> caseFiles() throws IOException {
        try (final var files = Files.list(CASES)) {
            return files.filter(f -> f.getFileName().toString().endsWith("ParityTest.java")).sorted().toList();
        }
    }

    private static Set<String> find(Pattern pattern, String text) {
        final var result = new TreeSet<String>();
        final var matcher = pattern.matcher(text);
        while (matcher.find()) result.add(matcher.group(1));
        return result;
    }
}
