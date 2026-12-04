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
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/**
 * Wraps another collector and adds an {@code application_id} label to the metrics of Kafka Streams
 * and its Kafka clients. Kafka Streams names its clients and threads
 * {@code <application.id>-<process UUID>-<suffix>}, for example
 * {@code io.ksml.example.processor-2b74d04b-002f-4e10-9f5c-2f225e6e3ac2-StreamThread-1-consumer}, so the
 * label value is the part before the UUID. Metric names, HELP texts, values and types are passed
 * through unchanged.
 * <p>
 * The JMX exporter can only add a label to a rule that also defines an explicit metric name, and
 * naming a rule discards the labels it derives from the bean properties ({@code client_id},
 * {@code thread_id}, ...). Adding the label after collection keeps those labels.
 */
@RequiredArgsConstructor
public final class ApplicationIdLabelCollector implements MultiCollector {
    static final String APPLICATION_ID_LABEL = "application_id";

    // Labels that hold the client or thread name; client-level metrics have client_id, the thread,
    // task, processor node and store metrics of Kafka Streams have thread_id.
    private static final List<String> SOURCE_LABELS = List.of("client_id", "thread_id");

    // <application.id>-<8hex>-<4hex>-<4hex>-<4hex>-<12hex>, followed by a suffix or nothing
    private static final Pattern APPLICATION_ID = Pattern.compile(
            "^(.+?)-\\p{XDigit}{8}-\\p{XDigit}{4}-\\p{XDigit}{4}-\\p{XDigit}{4}-\\p{XDigit}{12}(?:-.*)?$");

    private final MultiCollector delegate;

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
            builder.metricSnapshot(withApplicationId(snapshot));
        }
        return builder.build();
    }

    private MetricSnapshot withApplicationId(MetricSnapshot snapshot) {
        final var name = snapshot.getMetadata().getName();
        if (HelpEnrichingCollector.KAFKA_NAME_PREFIXES.stream().noneMatch(name::startsWith)) {
            return snapshot;
        }
        // Snapshots and their data points are immutable, so we rebuild them with the extra label. The
        // default configuration exports all Kafka metrics as gauges; counters are handled to be safe.
        if (snapshot instanceof GaugeSnapshot gauge) {
            final var dataPoints = gauge.getDataPoints().stream()
                    .map(dp -> new GaugeDataPointSnapshot(dp.getValue(), withApplicationId(dp.getLabels()),
                            dp.getExemplar(), dp.getScrapeTimestampMillis()))
                    .toList();
            return new GaugeSnapshot(gauge.getMetadata(), dataPoints);
        }
        if (snapshot instanceof CounterSnapshot counter) {
            final var dataPoints = counter.getDataPoints().stream()
                    .map(dp -> new CounterDataPointSnapshot(dp.getValue(), withApplicationId(dp.getLabels()),
                            dp.getExemplar(), dp.getCreatedTimestampMillis(), dp.getScrapeTimestampMillis()))
                    .toList();
            return new CounterSnapshot(counter.getMetadata(), dataPoints);
        }
        return snapshot;
    }

    private static Labels withApplicationId(Labels labels) {
        // Kafka Streams sets application_id itself on some metrics (client_state); a label name may
        // occur only once.
        if (labels.contains(APPLICATION_ID_LABEL)) {
            return labels;
        }
        for (final var sourceLabel : SOURCE_LABELS) {
            final var value = labels.get(sourceLabel);
            if (value == null) {
                continue;
            }
            // A client.id set in the configuration has no UUID; then there is no application id to take.
            final var matcher = APPLICATION_ID.matcher(value);
            return matcher.matches() ? labels.add(APPLICATION_ID_LABEL, matcher.group(1)) : labels;
        }
        return labels;
    }
}
