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
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that the case and finding tables in {@code developerdocs/parity-tests.md} match the cases in the code.
 */
class ParityCodesDocTest {
    private static final Path DOC = Paths.get("..", "developerdocs", "parity-tests.md");
    private static final Path CASES = Paths.get("src", "test", "java", "io", "axual", "ksml", "parity");

    @Test
    void everyCaseIsInTheCasesTable() throws IOException {
        assertThat(find(Pattern.compile("(?m)^\\| (C\\d+[a-z]?) \\|"), Files.readString(DOC)))
                .as("cases in the Cases table of %s", DOC)
                .isEqualTo(find(Pattern.compile("\\(\\s*\"(C\\d+[a-z]?)\",\\s*\""), caseSources()));
    }

    @Test
    void everyMarkerIsAnOpenFinding() throws IOException {
        assertThat(find(Pattern.compile("(?m)^\\| (F\\d+) \\|[^|]*\\| Open \\|"), Files.readString(DOC)))
                .as("open findings in the Findings table of %s", DOC)
                .containsAll(find(Pattern.compile("knownDifference\\(\"(F\\d+)\""), caseSources()));
    }

    private static String caseSources() throws IOException {
        final var sb = new StringBuilder();
        try (final var files = Files.list(CASES)) {
            for (final var file : files.filter(f -> f.getFileName().toString().endsWith("ParityTest.java")).sorted().toList()) {
                sb.append(Files.readString(file));
            }
        }
        return sb.toString();
    }

    private static Set<String> find(Pattern pattern, String text) {
        final var result = new TreeSet<String>();
        final var matcher = pattern.matcher(text);
        while (matcher.find()) result.add(matcher.group(1));
        return result;
    }
}
