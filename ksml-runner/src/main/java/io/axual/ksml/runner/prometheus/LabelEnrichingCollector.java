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

import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.registry.PrometheusScrapeRequest;
import io.prometheus.metrics.model.snapshots.CounterSnapshot;
import io.prometheus.metrics.model.snapshots.CounterSnapshot.CounterDataPointSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot.GaugeDataPointSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;

import java.util.List;
import java.util.function.Predicate;

/**
 * Wraps another collector and adds labels to the data points of some of its metrics. Metric names,
 * HELP texts, values and types are passed through unchanged.
 * <p>
 * The JMX exporter can only add a label to a rule that also defines an explicit metric name, and
 * naming a rule discards the labels it derives from the bean properties ({@code client_id},
 * {@code thread_id}, ...). Adding labels after collection keeps those labels.
 */
abstract class LabelEnrichingCollector implements MultiCollector {
    private final MultiCollector delegate;

    protected LabelEnrichingCollector(MultiCollector delegate) {
        this.delegate = delegate;
    }

    /** Whether the data points of the metric with this name may get labels. */
    protected abstract boolean enriches(String metricName);

    /** The labels of a data point with the added labels, or the same labels when none apply. */
    protected abstract Labels enrich(Labels labels);

    @Override
    public MetricSnapshots collect() {
        return enrich(delegate.collect());
    }

    @Override
    public MetricSnapshots collect(Predicate<String> includedNames) {
        return enrich(delegate.collect(includedNames));
    }

    @Override
    public MetricSnapshots collect(Predicate<String> includedNames, PrometheusScrapeRequest scrapeRequest) {
        return enrich(delegate.collect(includedNames, scrapeRequest));
    }

    @Override
    public List<String> getPrometheusNames() {
        return delegate.getPrometheusNames();
    }

    private MetricSnapshots enrich(MetricSnapshots snapshots) {
        final var builder = MetricSnapshots.builder();
        for (final var snapshot : snapshots) {
            builder.metricSnapshot(enrich(snapshot));
        }
        return builder.build();
    }

    private MetricSnapshot enrich(MetricSnapshot snapshot) {
        if (!enriches(snapshot.getMetadata().getName())) {
            return snapshot;
        }
        // Snapshots and their data points are immutable, so we rebuild them with the extra labels. The
        // default configuration exports all Kafka metrics as gauges; counters are handled to be safe.
        if (snapshot instanceof GaugeSnapshot gauge) {
            final var dataPoints = gauge.getDataPoints().stream()
                    .map(dp -> new GaugeDataPointSnapshot(dp.getValue(), enrich(dp.getLabels()),
                            dp.getExemplar(), dp.getScrapeTimestampMillis()))
                    .toList();
            return new GaugeSnapshot(gauge.getMetadata(), dataPoints);
        }
        if (snapshot instanceof CounterSnapshot counter) {
            final var dataPoints = counter.getDataPoints().stream()
                    .map(dp -> new CounterDataPointSnapshot(dp.getValue(), enrich(dp.getLabels()),
                            dp.getExemplar(), dp.getCreatedTimestampMillis(), dp.getScrapeTimestampMillis()))
                    .toList();
            return new CounterSnapshot(counter.getMetadata(), dataPoints);
        }
        return snapshot;
    }
}
