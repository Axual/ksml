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

import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.metric.MetricName;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.metric.MetricsRegistry;

import java.util.Map;
import java.util.TreeMap;

/**
 * Counts notation events in the metrics registry of KSML.
 */
public class MetricsRegistryNotationMetrics implements NotationMetrics {
    private final MetricsRegistry registry;

    public MetricsRegistryNotationMetrics(MetricsRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void increment(String name, Map<String, String> tags) {
        var metricTags = new MetricTags();
        // Sorted, so the same tags in another order give the same counter
        if (tags != null) {
            for (final var tag : new TreeMap<>(tags).entrySet()) {
                metricTags = metricTags.append(tag.getKey(), tag.getValue());
            }
        }
        final var metricName = new MetricName(name, metricTags);
        // The registry refuses a second registration, so get the counter first. Lock it, so two threads do not both register.
        synchronized (registry) {
            final var counter = registry.getCounter(metricName);
            (counter != null ? counter : registry.registerCounter(metricName)).inc();
        }
    }
}
