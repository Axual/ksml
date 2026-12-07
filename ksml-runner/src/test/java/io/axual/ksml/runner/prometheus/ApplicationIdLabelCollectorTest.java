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

import io.axual.ksml.metric.ProcessorNodeLabels;
import io.axual.ksml.runner.config.PrometheusConfig;
import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.registry.PrometheusScrapeRequest;
import io.prometheus.metrics.model.snapshots.CounterSnapshot;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static io.axual.ksml.runner.prometheus.ApplicationIdLabelCollector.APPLICATION_ID_LABEL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * Tests for {@link ApplicationIdLabelCollector}. Runs entirely in-process (no external system): one
 * group drives the real Prometheus JMX exporter against Kafka metrics registered as in-JVM MBeans and
 * the shipped default configuration, the other exercises the label logic with a stub delegate.
 */
class ApplicationIdLabelCollectorTest {
    private static final String APP_ID = "io.ksml.example.processor";
    private static final String CLIENT_ID = APP_ID + "-2b74d04b-002f-4e10-9f5c-2f225e6e3ac2";

    @Nested
    @DisplayName("Kafka metrics through the real JMX exporter and shipped default configuration")
    class ViaJmxExporter {
        private final List<Metrics> kafkaMetrics = new ArrayList<>();

        @BeforeEach
        void registerKafkaMetricsAsJmxBeans() {
            // Kafka Streams and the Kafka clients report their metrics to JMX this way, with the
            // namespace as JMX domain and the tags as bean properties
            register("kafka.consumer", "assigned-partitions", "consumer-coordinator-metrics",
                    Map.of("client-id", CLIENT_ID + "-StreamThread-1-consumer"));
            register("kafka.producer", "record-send-rate", "producer-metrics",
                    Map.of("client-id", CLIENT_ID + "-StreamThread-1-producer"));
            register("kafka.admin.client", "connection-count", "admin-client-metrics",
                    Map.of("client-id", CLIENT_ID + "-admin"));
            register("kafka.streams", "alive-stream-threads", "stream-metrics",
                    Map.of("client-id", CLIENT_ID));
            register("kafka.streams", "poll-rate", "stream-thread-metrics",
                    Map.of("thread-id", CLIENT_ID + "-StreamThread-1"));
        }

        private void register(String namespace, String name, String group, Map<String, String> tags) {
            final var metrics = new Metrics(new MetricConfig(), List.of(new JmxReporter()), Time.SYSTEM,
                    new KafkaMetricsContext(namespace));
            final var sensor = metrics.sensor(name);
            sensor.add(metrics.metricName(name, group, "A description", tags), new Value());
            sensor.record(1.0);
            kafkaMetrics.add(metrics);
        }

        @AfterEach
        void cleanup() {
            kafkaMetrics.forEach(Metrics::close);
        }

        @Test
        @DisplayName("PrometheusExport wiring adds application_id to Kafka metrics and keeps their labels and HELP")
        void addsApplicationIdThroughWiring() throws Exception {
            final var prometheusConfig = new PrometheusConfig();
            prometheusConfig.enabled(true);
            final var registry = new PrometheusRegistry();
            PrometheusExport.registerJmxCollectorWithHelpText(registry, prometheusConfig.getConfigFile(),
                    new StreamsMetricLabels(APP_ID, null, ProcessorNodeLabels.EMPTY));

            final var snapshots = registry.scrape();

            assertApplicationId(snapshots, "kafka_consumer_consumer_coordinator_metrics_assigned_partitions", "client_id");
            assertApplicationId(snapshots, "kafka_producer_producer_metrics_record_send_rate", "client_id");
            assertApplicationId(snapshots, "kafka_admin_client_admin_client_metrics_connection_count", "client_id");
            assertApplicationId(snapshots, "kafka_streams_stream_metrics_alive_stream_threads", "client_id");
            assertApplicationId(snapshots, "kafka_streams_stream_thread_metrics_poll_rate", "thread_id");
            // HelpEnrichingCollector still runs inside the wrapper
            assertEquals("A description", byName(snapshots, "kafka_streams_stream_metrics_alive_stream_threads").getMetadata().getHelp());
        }

        private void assertApplicationId(MetricSnapshots snapshots, String name, String sourceLabel) {
            final var labels = byName(snapshots, name).getDataPoints().get(0).getLabels();
            assertEquals(APP_ID, labels.get(APPLICATION_ID_LABEL), "Wrong application_id on " + name + ": " + labels);
            assertFalse(labels.get(sourceLabel) == null, "Lost the " + sourceLabel + " label on " + name + ": " + labels);
        }
    }

    @Nested
    @DisplayName("Label logic with a stub delegate")
    class WithStubDelegate {

        @Test
        @DisplayName("Adds the application.id to the clients and threads of Kafka Streams, from client_id or thread_id")
        void addsApplicationIdOfKafkaStreams() {
            final var result = collect(
                    gauge("kafka_consumer_consumer_metrics_connection_count", Labels.of("client_id", CLIENT_ID + "-StreamThread-1-restore-consumer")),
                    gauge("kafka_streams_stream_metrics_alive_stream_threads", Labels.of("client_id", CLIENT_ID)),
                    gauge("kafka_streams_stream_task_metrics_process_rate", Labels.of("task_id", "0_0", "thread_id", CLIENT_ID + "-StreamThread-2")),
                    gauge("kafka_streams_stream_thread_metrics_poll_rate", Labels.of("thread_id", CLIENT_ID + "-GlobalStreamThread")));

            assertEquals(APP_ID, applicationIdOf(result, "kafka_consumer_consumer_metrics_connection_count"));
            assertEquals(APP_ID, applicationIdOf(result, "kafka_streams_stream_metrics_alive_stream_threads"));
            assertEquals(APP_ID, applicationIdOf(result, "kafka_streams_stream_task_metrics_process_rate"));
            assertEquals(APP_ID, applicationIdOf(result, "kafka_streams_stream_thread_metrics_poll_rate"));
        }

        @Test
        @DisplayName("Adds the application.id when client.id is set, so the names have no UUID")
        void addsApplicationIdWithClientId() {
            final var collector = new ApplicationIdLabelCollector(new StubCollector(MetricSnapshots.builder()
                    .metricSnapshot(gauge("kafka_consumer_consumer_metrics_connection_count", Labels.of("client_id", "orders-pod-1-StreamThread-1-consumer")))
                    .metricSnapshot(gauge("kafka_streams_stream_metrics_alive_stream_threads", Labels.of("client_id", "orders-pod-1")))
                    .build()), "orders-app", "orders-pod-1");

            final var result = collector.collect();

            assertEquals("orders-app", applicationIdOf(result, "kafka_consumer_consumer_metrics_connection_count"));
            assertEquals("orders-app", applicationIdOf(result, "kafka_streams_stream_metrics_alive_stream_threads"));
        }

        @Test
        @DisplayName("Adds no label to a client whose name only starts with client.id")
        void addsNoLabelForClientWithLongerName() {
            final var collector = new ApplicationIdLabelCollector(new StubCollector(MetricSnapshots.builder()
                    .metricSnapshot(gauge("kafka_producer_producer_metrics_record_send_rate", Labels.of("client_id", "orders2")))
                    .metricSnapshot(gauge("kafka_consumer_consumer_metrics_connection_count", Labels.of("client_id", "ordersync-consumer")))
                    .metricSnapshot(gauge("kafka_streams_stream_thread_metrics_poll_rate", Labels.of("thread_id", "orders-StreamThread-1")))
                    .build()), "orders-app", "orders");

            final var result = collector.collect();

            assertNull(applicationIdOf(result, "kafka_producer_producer_metrics_record_send_rate"));
            assertNull(applicationIdOf(result, "kafka_consumer_consumer_metrics_connection_count"));
            assertEquals("orders-app", applicationIdOf(result, "kafka_streams_stream_thread_metrics_poll_rate"));
        }

        @Test
        @DisplayName("Adds the whole application.id when it contains a UUID itself")
        void addsApplicationIdWithUuid() {
            final var applicationId = "team-a-1b2c3d4e-0000-1111-2222-333344445555";
            final var collector = new ApplicationIdLabelCollector(new StubCollector(MetricSnapshots.builder()
                    .metricSnapshot(gauge("kafka_streams_stream_thread_metrics_poll_rate",
                            Labels.of("thread_id", applicationId + "-2b74d04b-002f-4e10-9f5c-2f225e6e3ac2-StreamThread-1")))
                    .build()), applicationId, null);

            assertEquals(applicationId, applicationIdOf(collector.collect(), "kafka_streams_stream_thread_metrics_poll_rate"));
        }

        @Test
        @DisplayName("Adds no label for another client, without a client or thread id, or outside the Kafka families")
        void addsNoLabelForOtherClients() {
            final var result = collect(
                    gauge("kafka_producer_producer_metrics_record_send_rate", Labels.of("client_id", "producer-1")),
                    gauge("kafka_admin_client_admin_client_metrics_connection_count", Labels.of("node_id", "node--1")),
                    gauge("jvm_threads_current", Labels.of("client_id", CLIENT_ID)));

            assertNull(applicationIdOf(result, "kafka_producer_producer_metrics_record_send_rate"));
            assertNull(applicationIdOf(result, "kafka_admin_client_admin_client_metrics_connection_count"));
            assertNull(applicationIdOf(result, "jvm_threads_current"));
        }

        @Test
        @DisplayName("Adds no label without Kafka Streams in the runner")
        void addsNoLabelWithoutKafkaStreams() {
            final var metric = gauge("kafka_producer_producer_metrics_record_send_rate", Labels.of("client_id", CLIENT_ID));
            final var collector = new ApplicationIdLabelCollector(new StubCollector(MetricSnapshots.builder().metricSnapshot(metric).build()), null, null);

            assertSame(metric, byName(collector.collect(), "kafka_producer_producer_metrics_record_send_rate"));
        }

        @Test
        @DisplayName("Keeps an application_id that Kafka Streams set itself")
        void keepsExistingApplicationId() {
            final var result = collect(gauge("kafka_streams_stream_metrics_client_state",
                    Labels.of("application_id", "from-kafka", "client_id", CLIENT_ID)));

            assertEquals("from-kafka", applicationIdOf(result, "kafka_streams_stream_metrics_client_state"));
        }

        @Test
        @DisplayName("Keeps the counter type, value and other labels, and leaves other metrics as the same instance")
        void keepsTypeValueAndOtherMetrics() {
            final var counter = CounterSnapshot.builder()
                    .name("kafka_producer_producer_metrics_record_send")
                    .help("The total number of records sent.")
                    .dataPoint(CounterSnapshot.CounterDataPointSnapshot.builder()
                            .labels(Labels.of("client_id", CLIENT_ID + "-StreamThread-1-producer"))
                            .value(42.0)
                            .build())
                    .build();
            final var jvm = gauge("jvm_threads_current", Labels.EMPTY);
            final var result = new ApplicationIdLabelCollector(new StubCollector(
                    MetricSnapshots.builder().metricSnapshot(counter).metricSnapshot(jvm).build()), APP_ID, null).collect();

            final var enriched = assertInstanceOf(CounterSnapshot.class, byName(result, "kafka_producer_producer_metrics_record_send"));
            final var dataPoint = enriched.getDataPoints().get(0);
            assertEquals(42.0, dataPoint.getValue());
            assertEquals(APP_ID, dataPoint.getLabels().get(APPLICATION_ID_LABEL));
            assertEquals(CLIENT_ID + "-StreamThread-1-producer", dataPoint.getLabels().get("client_id"));
            assertEquals("The total number of records sent.", enriched.getMetadata().getHelp());
            assertSame(jvm, byName(result, "jvm_threads_current"));
        }

        @Test
        @DisplayName("Both predicate collect overloads and getPrometheusNames delegate and enrich")
        void delegatesAllCollectVariants() {
            final var stub = new StubCollector(MetricSnapshots.builder()
                    .metricSnapshot(gauge("kafka_streams_stream_metrics_alive_stream_threads", Labels.of("client_id", CLIENT_ID)))
                    .build());
            final var collector = new ApplicationIdLabelCollector(stub, APP_ID, null);
            final Predicate<String> all = name -> true;

            assertEquals(stub.getPrometheusNames(), collector.getPrometheusNames());
            assertEquals(APP_ID, applicationIdOf(collector.collect(all), "kafka_streams_stream_metrics_alive_stream_threads"));
            assertEquals(APP_ID, applicationIdOf(collector.collect(all, (PrometheusScrapeRequest) null), "kafka_streams_stream_metrics_alive_stream_threads"));
        }

        private MetricSnapshots collect(MetricSnapshot... snapshots) {
            final var builder = MetricSnapshots.builder();
            for (final var snapshot : snapshots) {
                builder.metricSnapshot(snapshot);
            }
            return new ApplicationIdLabelCollector(new StubCollector(builder.build()), APP_ID, null).collect();
        }
    }

    private static GaugeSnapshot gauge(String name, Labels labels) {
        return GaugeSnapshot.builder()
                .name(name)
                .dataPoint(GaugeSnapshot.GaugeDataPointSnapshot.builder().labels(labels).value(1.0).build())
                .build();
    }

    private static String applicationIdOf(MetricSnapshots snapshots, String name) {
        return byName(snapshots, name).getDataPoints().get(0).getLabels().get(APPLICATION_ID_LABEL);
    }

    private static MetricSnapshot byName(MetricSnapshots snapshots, String name) {
        return snapshots.stream()
                .filter(s -> s.getMetadata().getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No exported metric '" + name + "'. Exported names: "
                        + snapshots.stream().map(s -> s.getMetadata().getName()).sorted().toList()));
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
            return List.of("kafka_streams_stream_metrics_alive_stream_threads");
        }
    }
}
