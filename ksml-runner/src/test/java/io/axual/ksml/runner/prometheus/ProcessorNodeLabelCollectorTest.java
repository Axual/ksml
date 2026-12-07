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

import io.axual.ksml.metric.MetricTag;
import io.axual.ksml.metric.ProcessorNodeLabels;
import io.axual.ksml.runner.config.PrometheusConfig;
import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.registry.PrometheusScrapeRequest;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import org.apache.kafka.common.metrics.JmxReporter;
import org.apache.kafka.common.metrics.KafkaMetricsContext;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.stats.Value;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static io.axual.ksml.runner.prometheus.ApplicationIdLabelCollector.APPLICATION_ID_LABEL;
import static io.axual.ksml.runner.prometheus.ProcessorNodeLabelCollector.NAMESPACE_LABEL;
import static io.axual.ksml.runner.prometheus.ProcessorNodeLabelCollector.PIPELINE_LABEL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * Tests for {@link ProcessorNodeLabelCollector}. Runs entirely in-process: one group drives the real
 * Prometheus JMX exporter against a per-node metric of Kafka Streams registered as an in-JVM MBean,
 * the other exercises the label logic with a stub delegate.
 */
class ProcessorNodeLabelCollectorTest {
    private static final String APPLICATION_ID = "io.ksml.example.processor";
    private static final String THREAD_ID = APPLICATION_ID + "-2b74d04b-002f-4e10-9f5c-2f225e6e3ac2-StreamThread-1";
    private static final String LATENCY = "kafka_streams_stream_processor_node_metrics_record_e2e_latency_avg";

    private static final String NESTED_BRANCH_NODE = "shop_pipelines_returns_branch_branch2_branch_branch1_forEach";
    // Source "orders" is read by pipelines audit and billing, source "stock_updates" only by stock
    private static final ProcessorNodeLabels NODE_LABELS = nodeLabels();

    private static ProcessorNodeLabels nodeLabels() {
        final ProcessorSupplier<Object, Object, Object, Object> supplier = NoOpProcessor::new;
        final var topology = new Topology()
                .addSource("orders", "orders")
                .addProcessor("shop_log-order", supplier, "orders")
                .addProcessor("shop_pipelines_billing_to", supplier, "orders")
                .addSource("stock_updates", "stock_updates")
                .addProcessor("shop_pipelines_stock_forEach", supplier, "stock_updates")
                .addSource("returns", "returns")
                .addProcessor(NESTED_BRANCH_NODE, supplier, "returns");
        return ProcessorNodeLabels.of(topology.describe(), Map.of(
                "shop_log-order", new ProcessorNodeLabels.Labels("shop", "audit"),
                "shop_pipelines_billing_to", new ProcessorNodeLabels.Labels("shop", "billing"),
                "shop_pipelines_stock_forEach", new ProcessorNodeLabels.Labels("shop", "stock"),
                NESTED_BRANCH_NODE, new ProcessorNodeLabels.Labels("shop", "returns",
                        List.of(new MetricTag("branch", "branch2"), new MetricTag("branch_2", "branch1")))));
    }

    @Nested
    @DisplayName("A per-node metric through the real JMX exporter and shipped default configuration")
    class ViaJmxExporter {
        private Metrics metrics;

        @BeforeEach
        void registerNodeMetricAsJmxBean() {
            // Kafka Streams reports its per-node metrics to JMX this way
            metrics = new Metrics(new MetricConfig(), List.of(new JmxReporter()), Time.SYSTEM, new KafkaMetricsContext("kafka.streams"));
            final var sensor = metrics.sensor("record-e2e-latency-avg");
            sensor.add(metrics.metricName("record-e2e-latency-avg", "stream-processor-node-metrics", "The average end-to-end latency of a record",
                    Map.of("thread-id", THREAD_ID, "task-id", "0_0", "processor-node-id", "shop_log-order")), new Value());
            sensor.record(10.25);
        }

        @AfterEach
        void cleanup() {
            metrics.close();
        }

        @Test
        @DisplayName("PrometheusExport wiring adds namespace and pipeline, and keeps the other labels")
        void addsNamespaceAndPipelineThroughWiring() throws Exception {
            final var prometheusConfig = new PrometheusConfig();
            prometheusConfig.enabled(true);
            final var registry = new PrometheusRegistry();
            PrometheusExport.registerJmxCollectorWithHelpText(registry, prometheusConfig.getConfigFile(),
                    new StreamsMetricLabels(APPLICATION_ID, APPLICATION_ID + "-", NODE_LABELS));

            final var labels = labelsOf(registry.scrape(), LATENCY);

            assertEquals("shop", labels.get(NAMESPACE_LABEL), labels.toString());
            assertEquals("audit", labels.get(PIPELINE_LABEL), labels.toString());
            assertEquals("shop_log-order", labels.get("processor_node_id"), labels.toString());
            assertEquals("0_0", labels.get("task_id"), labels.toString());
            assertEquals(APPLICATION_ID, labels.get(APPLICATION_ID_LABEL), labels.toString());
        }
    }

    @Nested
    @DisplayName("Label logic with a stub delegate")
    class WithStubDelegate {

        @Test
        @DisplayName("Adds namespace and pipeline for a node in one pipeline, only namespace for a node of several")
        void addsLabelsOfTheNode() {
            final var result = collect(
                    gauge(LATENCY, Labels.of("processor_node_id", "stock_updates")),
                    gauge(LATENCY + "_shared", Labels.of("processor_node_id", "orders")));

            assertEquals("shop", labelsOf(result, LATENCY).get(NAMESPACE_LABEL));
            assertEquals("stock", labelsOf(result, LATENCY).get(PIPELINE_LABEL));
            assertEquals("shop", labelsOf(result, LATENCY + "_shared").get(NAMESPACE_LABEL));
            assertNull(labelsOf(result, LATENCY + "_shared").get(PIPELINE_LABEL));
        }

        @Test
        @DisplayName("Adds the branches of a node in a branch, and no branch label for other nodes")
        void addsBranchLabels() {
            final var result = collect(
                    gauge(LATENCY, Labels.of("processor_node_id", NESTED_BRANCH_NODE)),
                    gauge(LATENCY + "_other", Labels.of("processor_node_id", "stock_updates")));

            final var labels = labelsOf(result, LATENCY);
            assertEquals("returns", labels.get(PIPELINE_LABEL));
            assertEquals("branch2", labels.get("branch"));
            assertEquals("branch1", labels.get("branch_2"));
            assertNull(labelsOf(result, LATENCY + "_other").get("branch"));
        }

        @Test
        @DisplayName("Adds no labels for an unknown node, a data point without a node, or another metric")
        void addsNoLabels() {
            final var other = gauge("kafka_streams_stream_task_metrics_process_rate", Labels.of("processor_node_id", "orders"));
            final var result = collect(
                    gauge(LATENCY, Labels.of("processor_node_id", "unknown")),
                    gauge(LATENCY + "_without_node", Labels.of("task_id", "0_0")),
                    other);

            assertNull(labelsOf(result, LATENCY).get(NAMESPACE_LABEL));
            assertNull(labelsOf(result, LATENCY + "_without_node").get(NAMESPACE_LABEL));
            assertSame(other, byName(result, "kafka_streams_stream_task_metrics_process_rate"));
        }

        @Test
        @DisplayName("Keeps a namespace or pipeline label that is already there")
        void keepsExistingLabels() {
            final var result = collect(gauge(LATENCY, Labels.of("processor_node_id", "stock_updates", "namespace", "other")));

            assertEquals("other", labelsOf(result, LATENCY).get(NAMESPACE_LABEL));
            assertNull(labelsOf(result, LATENCY).get(PIPELINE_LABEL));
        }

        private MetricSnapshots collect(MetricSnapshot... snapshots) {
            final var builder = MetricSnapshots.builder();
            for (final var snapshot : snapshots) {
                builder.metricSnapshot(snapshot);
            }
            return new ProcessorNodeLabelCollector(new StubCollector(builder.build()), NODE_LABELS).collect();
        }
    }

    private static GaugeSnapshot gauge(String name, Labels labels) {
        return GaugeSnapshot.builder()
                .name(name)
                .dataPoint(GaugeSnapshot.GaugeDataPointSnapshot.builder().labels(labels).value(1.0).build())
                .build();
    }

    private static Labels labelsOf(MetricSnapshots snapshots, String name) {
        return byName(snapshots, name).getDataPoints().get(0).getLabels();
    }

    private static MetricSnapshot byName(MetricSnapshots snapshots, String name) {
        return snapshots.stream()
                .filter(s -> s.getMetadata().getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No exported metric '" + name + "'. Exported names: "
                        + snapshots.stream().map(s -> s.getMetadata().getName()).sorted().toList()));
    }

    private static final class NoOpProcessor implements Processor<Object, Object, Object, Object> {
        @Override
        public void process(Record<Object, Object> rec) {
            // Only the topology is used
        }
    }

    /** Minimal delegate that returns a fixed set of snapshots for every collect variant. */
    private static final class StubCollector implements MultiCollector {
        private final MetricSnapshots snapshots;

        private StubCollector(MetricSnapshots snapshots) {
            this.snapshots = snapshots;
        }

        @Override
        public MetricSnapshots collect() {
            return snapshots;
        }

        @Override
        public MetricSnapshots collect(Predicate<String> includedNames) {
            return snapshots;
        }

        @Override
        public MetricSnapshots collect(Predicate<String> includedNames, PrometheusScrapeRequest scrapeRequest) {
            return snapshots;
        }

        @Override
        public List<String> getPrometheusNames() {
            return List.of(LATENCY);
        }
    }
}
