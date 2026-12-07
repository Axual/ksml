package io.axual.ksml.runner.backend;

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

import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.metric.KsmlMetricsReporter;
import io.axual.ksml.metric.KsmlTagEnricher;
import io.axual.ksml.metric.MetricTag;
import io.axual.ksml.metric.ProcessorNodeLabels.Labels;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.graalvm.home.Version;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * The runner gives the namespace and pipeline of the nodes of the topology that it built to the metrics: through
 * {@code processorNodeLabels()} to the Prometheus export, and to the {@link KsmlTagEnricher} of the e2e latency
 * metrics. {@code ProcessorNodeLabelsTest} tests the labels themselves.
 */
@EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
class KafkaStreamsRunnerMetricLabelsTest {
    private static final String DEFINITION = """
            streams:
              orders:
                topic: orders
                keyType: string
                valueType: string
              invoices:
                topic: invoices
                keyType: string
                valueType: string
            pipelines:
              audit:
                from: orders
                via:
                  - name: log-order
                    type: peek
                    forEach:
                      code: log.info("order {}", key)
                to: invoices
            """;

    @TempDir
    Path stateDirectory;

    static boolean isRunningOnGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeAll
    static void registerNotations() {
        final var jsonNotation = new JsonNotation();
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
    }

    @Test
    @DisplayName("the Prometheus export and the e2e latency metrics get the labels of the topology that the runner built")
    void labelsOfBuiltTopology() throws Exception {
        final var streamsProperties = new AtomicReference<Properties>();
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.<String, TopologyDefinition>of("definition", new TopologyDefinitionParser("test")
                        .parse(ParseNode.fromRoot(YAMLObjectMapper.INSTANCE.readValue(DEFINITION, JsonNode.class), "test"))))
                .kafkaConfig(Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "test-id", StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "mock:9092"))
                .storageDirectory(stateDirectory.toString())
                .build();

        try (final var runner = new KafkaStreamsRunner(config, (_, properties) -> {
            streamsProperties.set(properties);
            return mock(KafkaStreams.class);
        }, TestAdmins.withoutTopics())) {
            final var audit = new Labels("test", "audit");
            assertThat(runner.processorNodeLabels().get("test_log-order")).isEqualTo(audit);
            assertThat(runner.processorNodeLabels().get("orders")).isEqualTo(audit);
            final var metricLabels = runner.metricLabels();
            assertThat(metricLabels.applicationId()).isEqualTo("test-id");
            assertThat(metricLabels.clientIdPrefix()).isEqualTo("test-id-");
            assertThat(metricLabels.processorNodeLabels().get("test_log-order")).isEqualTo(audit);

            final var enricher = (KsmlTagEnricher) streamsProperties.get().get(KsmlMetricsReporter.ENRICHER_INSTANCE_CONFIG);
            final var e2eName = enricher.toKsmlMetricName(new MetricName("record-e2e-latency-avg", KsmlTagEnricher.STREAM_PROCESSOR_GROUP, "",
                    Map.of("processor-node-id", "test_log-order", "task-id", "0_0")));
            assertThat(e2eName).isNotNull();
            assertThat(e2eName.tags()).contains(new MetricTag("namespace", "test"), new MetricTag("pipeline", "audit"));
        }
    }

    @Test
    @DisplayName("the clients of Kafka Streams are named after client.id when it is set, and after the application.id otherwise")
    void clientIdPrefix() {
        assertThat(KafkaStreamsRunner.clientIdPrefix(Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "orders-app")))
                .isEqualTo("orders-app-");
        assertThat(KafkaStreamsRunner.clientIdPrefix(Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "orders-app", StreamsConfig.CLIENT_ID_CONFIG, "")))
                .isEqualTo("orders-app-");
        assertThat(KafkaStreamsRunner.clientIdPrefix(Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "orders-app", StreamsConfig.CLIENT_ID_CONFIG, "orders-pod-1")))
                .isEqualTo("orders-pod-1");
    }
}
