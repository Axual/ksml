package io.axual.ksml.runner.prometheus;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.dataformat.yaml.YAMLMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Helm chart has its own copy of the JMX exporter config in {@code prometheus.config}, and its README shows that
 * copy as the default value. Both must stay the same as the runner's built-in config, or the chart exports other
 * metrics and labels than a runner without the chart.
 */
class HelmChartPrometheusConfigTest {
    private static final ObjectMapper YAML = new YAMLMapper();
    private static final ObjectMapper JSON = new JsonMapper();
    private static final String README_ROW_START = "| prometheus.config ";

    @Test
    @DisplayName("prometheus.config of the Helm chart is the same as the built-in Prometheus config")
    void chartConfigIsTheSameAsBuiltInConfig() throws IOException {
        final var chartValues = chartFile("values.yaml");
        final JsonNode chartConfig = YAML.readTree(chartValues.toFile()).path("prometheus").path("config");

        assertEquals(builtInConfig(), chartConfig);
    }

    @Test
    @DisplayName("The default of prometheus.config in the Helm chart README is the built-in Prometheus config")
    void readmeDefaultIsTheSameAsBuiltInConfig() throws IOException {
        final var row = Files.readAllLines(chartFile("README.md")).stream()
                .filter(line -> line.startsWith(README_ROW_START))
                .findFirst()
                .orElseThrow(() -> new AssertionError("README has no prometheus.config row"));
        // The default is the JSON between the first "`{" and the last "}`"; Markdown tables escape "|" as "\|"
        final var escapedJson = row.substring(row.indexOf("`{") + 1, row.lastIndexOf("}`") + 1);
        assertFalse(escapedJson.replace("\\|", "").contains("|"), "README row has a \"|\" that is not escaped as \"\\|\", which breaks the table");

        assertEquals(builtInConfig(), JSON.readTree(escapedJson.replace("\\|", "|")));
    }

    private JsonNode builtInConfig() throws IOException {
        try (final var builtIn = getClass().getResourceAsStream("/prometheus/default_config.yaml")) {
            assertNotNull(builtIn, "built-in Prometheus config not found");
            return YAML.readTree(builtIn);
        }
    }

    private static Path chartFile(String name) {
        // Surefire sets basedir to the module folder, also when Maven runs from the repo root
        final var file = Path.of(System.getProperty("basedir", "")).toAbsolutePath().getParent()
                .resolve("packaging/helm-charts/ksml").resolve(name);
        assertTrue(Files.isRegularFile(file), "Helm chart file not found: " + file);
        return file;
    }
}
