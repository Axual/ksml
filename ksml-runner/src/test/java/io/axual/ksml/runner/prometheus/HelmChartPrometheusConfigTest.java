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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The Helm chart has its own copy of the JMX exporter config in {@code prometheus.config}. It must stay the same as
 * the runner's built-in config, or the chart exports other metrics and labels than a runner without the chart.
 */
class HelmChartPrometheusConfigTest {
    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

    @Test
    @DisplayName("prometheus.config of the Helm chart is the same as the built-in Prometheus config")
    void chartConfigIsTheSameAsBuiltInConfig() throws Exception {
        final var chartValues = Path.of("").toAbsolutePath().getParent()
                .resolve("packaging/helm-charts/ksml/values.yaml");
        final JsonNode chartConfig = YAML.readTree(chartValues.toFile()).path("prometheus").path("config");

        try (final var builtIn = getClass().getResourceAsStream("/prometheus/default_config.yaml")) {
            assertNotNull(builtIn, "built-in Prometheus config not found");
            assertEquals(YAML.readTree(builtIn), chartConfig);
        }
    }
}
