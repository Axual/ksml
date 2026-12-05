package io.axual.ksml.runner.notation;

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

import io.axual.ksml.metric.MetricName;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.metric.MetricsRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MetricsRegistryNotationMetricsTest {

    @Test
    @DisplayName("increment adds one to the counter with the given name and sorted tags")
    void incrementCountsInTheRegistry() {
        final var registry = new MetricsRegistry();
        final var metrics = new MetricsRegistryNotationMetrics(registry);
        final var tags = new LinkedHashMap<String, String>();
        tags.put("topic", "sensors");
        tags.put("notation", "protobuf_two");

        metrics.increment("records-failed", tags);
        metrics.increment("records-failed", Map.of("notation", "protobuf_two", "topic", "sensors"));

        final var expectedTags = new MetricTags().append("notation", "protobuf_two").append("topic", "sensors");
        assertThat(registry.getCounter(new MetricName("records-failed", expectedTags)).getCount()).isEqualTo(2);
    }
}
