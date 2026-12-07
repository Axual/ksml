package io.axual.ksml.integration;

/*-
 * ========================LICENSE_START=================================
 * KSML Integration Tests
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

import io.axual.ksml.integration.testutil.KSMLRunnerTestUtil;
import io.axual.ksml.integration.testutil.KSMLRunnerTestUtil.KSMLRunnerWrapper;
import io.axual.ksml.integration.testutil.SharedKsmlInfra;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.axual.ksml.integration.testutil.KafkaTestUtil.createTopics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Checks the labels that the Prometheus export adds to the metrics of a real Kafka Streams run: {@code application_id}
 * on the metrics of Kafka Streams and its clients, which Kafka Streams names {@code <application.id>-<process UUID>-...},
 * and {@code namespace}, {@code pipeline} and {@code branch} on the per-node metrics and the
 * {@code ksml_record_e2e_latency_*} metrics.
 */
class MetricLabelsIT {
    private static final String RESOURCES = "/metric-labels";
    private static final String RUNNER_CONFIG = "ksml-runner.yaml";
    private static final String APPLICATION_ID = "io.ksml.metric.labels.test";
    private static final String INPUT_TOPIC = "metric_labels_orders";
    private static final String OUTPUT_TOPIC = "metric_labels_orders_a";
    private static final String PRODUCED_TOPIC = "metric_labels_produced";
    private static final String PRODUCER_CLIENT_ID = "metric-labels-producer";
    // The node of the second branch, named after namespace (the definition name), pipeline and branch
    private static final String FOR_EACH_NODE = "processor_pipelines_route_branch_branch2_forEach";
    private static final Duration TIMEOUT = Duration.ofSeconds(90);
    // name{label="value",...} value
    private static final Pattern SAMPLE = Pattern.compile("^(\\w+)\\{(.*)} \\S+$");

    @TempDir
    Path workDirectory;

    private KSMLRunnerWrapper runner;

    @AfterEach
    void cleanUp() {
        if (runner != null) runner.stop();
    }

    private record Sample(String name, Map<String, String> labels) {
    }

    @Test
    void metricsOfRealKafkaStreamsHaveLabels() throws Exception {
        final var bootstrapServers = SharedKsmlInfra.kafka().getBootstrapServers();
        createTopics(bootstrapServers, List.of(INPUT_TOPIC, OUTPUT_TOPIC));

        final var port = freePort();
        final var configPath = KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES,
                new String[]{RUNNER_CONFIG, "processor.yaml"}, bootstrapServers, null, null);
        Files.writeString(configPath, Files.readString(configPath).replace("port: 9999", "port: " + port));
        runner = new KSMLRunnerWrapper(configPath, Map.of());
        runner.start();

        produceOrders(bootstrapServers);
        KSMLRunnerTestUtil.waitForTopicMessages(bootstrapServers, OUTPUT_TOPIC, 1, TIMEOUT);

        // The e2e latency metrics show up when the nodes processed their first record
        final var samples = await().atMost(TIMEOUT).pollInterval(Duration.ofSeconds(1)).ignoreExceptions()
                .until(() -> scrape(port), result -> result.stream().anyMatch(s -> isE2eLatencyOf(s, "ksml_record_e2e_latency_avg_ms_value")));

        // Every metric of a client or thread has the application.id. The runner has only the clients of Kafka Streams,
        // which have no client.id, so Kafka Streams names them <application.id>-<process UUID>-...
        final var streamsClientMetrics = clientMetrics(samples);
        assertThat(streamsClientMetrics).as("metrics of the clients and threads of Kafka Streams")
                .anyMatch(s -> s.name().startsWith("kafka_consumer_") && s.labels().get("client_id").startsWith(APPLICATION_ID + "-")
                        && s.labels().get("client_id").endsWith("-StreamThread-1-consumer"))
                .anyMatch(s -> s.name().startsWith("kafka_producer_"))
                .anyMatch(s -> s.name().startsWith("kafka_admin_client_"))
                .anyMatch(s -> s.name().startsWith("kafka_streams_"))
                .allSatisfy(s -> assertThat(s.labels()).as(s.name()).containsEntry("application_id", APPLICATION_ID));

        // The per-node metrics of Kafka Streams and the e2e latency metrics of KSML have the same pipeline labels
        assertThat(samples.stream().filter(s -> isE2eLatencyOf(s, "kafka_streams_stream_processor_node_metrics_record_e2e_latency_avg")))
                .as("per-node metrics of %s", FOR_EACH_NODE)
                .isNotEmpty()
                .allSatisfy(s -> assertThat(s.labels()).as(s.name())
                        .containsEntry("namespace", "processor").containsEntry("pipeline", "route").containsEntry("branch", "branch2"));
        assertThat(samples.stream().filter(s -> isE2eLatencyOf(s, "ksml_record_e2e_latency_avg_ms_value")))
                .as("e2e latency metrics of %s", FOR_EACH_NODE)
                .isNotEmpty()
                .allSatisfy(s -> assertThat(s.labels()).as(s.name())
                        .containsEntry("namespace", "processor").containsEntry("pipeline", "route").containsEntry("branch", "branch2")
                        .containsEntry("operation_name", "forEach"));
    }

    @Test
    void metricsOfProducerOnlyAppHaveApplicationId() throws Exception {
        final var bootstrapServers = SharedKsmlInfra.kafka().getBootstrapServers();
        createTopics(bootstrapServers, List.of(PRODUCED_TOPIC));

        final var port = freePort();
        final var configPath = KSMLRunnerTestUtil.prepareTestEnvironment(workDirectory, RESOURCES,
                new String[]{RUNNER_CONFIG, "producer.yaml"}, bootstrapServers, null, null);
        // Only the producer, with a client.id, so the producer of producers: is named after it
        Files.writeString(configPath, Files.readString(configPath)
                .replace("port: 9999", "port: " + port)
                .replace("processor: processor.yaml", "producer: producer.yaml")
                .replace("application.id: " + APPLICATION_ID, "application.id: " + APPLICATION_ID + "\n  client.id: " + PRODUCER_CLIENT_ID));
        runner = new KSMLRunnerWrapper(configPath, Map.of());
        runner.start();

        KSMLRunnerTestUtil.waitForTopicMessages(bootstrapServers, PRODUCED_TOPIC, 1, TIMEOUT);

        final var samples = await().atMost(TIMEOUT).pollInterval(Duration.ofSeconds(1)).ignoreExceptions()
                .until(() -> scrape(port), result -> result.stream().anyMatch(s -> s.name().startsWith("kafka_producer_")));
        assertThat(clientMetrics(samples)).as("metrics of the producer of producers:")
                .anyMatch(s -> s.name().startsWith("kafka_producer_") && PRODUCER_CLIENT_ID.equals(s.labels().get("client_id")))
                .allSatisfy(s -> assertThat(s.labels()).as(s.name()).containsEntry("application_id", APPLICATION_ID));
    }

    // The metrics of all Kafka clients and Kafka Streams threads, whatever their name, so a client that the export
    // does not recognize fails the check
    private static List<Sample> clientMetrics(List<Sample> samples) {
        return samples.stream()
                .filter(s -> s.name().startsWith("kafka_"))
                .filter(s -> s.labels().containsKey("client_id") || s.labels().containsKey("thread_id"))
                .toList();
    }

    private static boolean isE2eLatencyOf(Sample sample, String name) {
        return sample.name().equals(name) && FOR_EACH_NODE.equals(sample.labels().get("processor_node_id"));
    }

    private static List<Sample> scrape(int port) throws IOException, InterruptedException {
        try (var client = HttpClient.newHttpClient()) {
            final var response = client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/metrics")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).as("status of /metrics").isEqualTo(200);
            return response.body().lines()
                    .map(SAMPLE::matcher)
                    .filter(Matcher::matches)
                    .map(m -> new Sample(m.group(1), parseLabels(m.group(2))))
                    .toList();
        }
    }

    // label="value",... where a value may contain \" and \\
    private static Map<String, String> parseLabels(String text) {
        final var labels = new HashMap<String, String>();
        var start = 0;
        while (start < text.length()) {
            final var assign = text.indexOf("=\"", start);
            if (assign < 0) break;
            final var value = new StringBuilder();
            var i = assign + 2;
            for (; i < text.length() && text.charAt(i) != '"'; i++) {
                if (text.charAt(i) == '\\' && i + 1 < text.length()) i++;
                value.append(text.charAt(i));
            }
            labels.put(text.substring(start, assign), value.toString());
            // Skip the closing quote and the comma
            start = i + 2;
        }
        return labels;
    }

    private static int freePort() throws IOException {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void produceOrders(String bootstrapServers) {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "a", "order 1"));
            producer.send(new ProducerRecord<>(INPUT_TOPIC, "b", "order 2"));
            producer.flush();
        }
    }
}
