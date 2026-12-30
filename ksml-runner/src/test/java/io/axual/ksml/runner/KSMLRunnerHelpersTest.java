package io.axual.ksml.runner;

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

import tools.jackson.databind.JsonNode;
import io.axual.ksml.client.serde.ResolvingDeserializer;
import io.axual.ksml.client.serde.ResolvingSerializer;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.base.BaseNotation;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.definition.PipelineDefinition;
import io.axual.ksml.definition.ProducerDefinition;
import io.axual.ksml.execution.ErrorHandler;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.metric.ProcessorNodeLabels;
import io.axual.ksml.runner.backend.KafkaStreamsRunner;
import io.axual.ksml.runner.backend.Runner;
import io.axual.ksml.runner.config.ApplicationServerConfig;
import io.axual.ksml.runner.config.ErrorHandlingConfig;
import io.axual.ksml.runner.config.ErrorHandlingConfig.ErrorTypeHandlingConfig;
import io.axual.ksml.runner.config.ErrorHandlingConfig.ErrorTypeHandlingConfig.Handler;
import io.axual.ksml.runner.config.KSMLConfig;
import io.axual.ksml.runner.config.NotationConfig;
import io.axual.ksml.runner.config.NotationConfig.NotationType;
import io.axual.ksml.runner.config.PrometheusConfig;
import io.axual.ksml.runner.config.SchemaRegistryConfig;
import io.axual.ksml.runner.config.internal.StringMap;
import io.axual.ksml.runner.exception.ConfigException;
import io.axual.ksml.runner.exception.RunnerException;
import io.axual.ksml.runner.prometheus.StreamsMetricLabels;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the pure helpers extracted from {@link KSMLRunner#main(String[])}: notation config
 * merging, definition splitting and error-handler wiring. These cover the branch-heavy logic that
 * used to be buried inside {@code main}.
 */
class KSMLRunnerHelpersTest {

    // ---- mergeNotationConfigs ------------------------------------------------------------------

    private static StringMap stringMap(String key, String value) {
        final var map = new StringMap();
        map.put(key, value);
        return map;
    }

    @Test
    @DisplayName("Without a schema registry or config the merged notation config is empty")
    void mergeWithoutRegistryOrConfig() {
        final var notationConfig = NotationConfig.builder().type(NotationType.JSON).build();

        assertThat(KSMLRunner.mergeNotationConfigs(notationConfig, Map.of())).isEmpty();
    }

    @Test
    @DisplayName("A referenced schema registry's config is included in the merged notation config")
    void mergeIncludesSchemaRegistryConfig() {
        final var srConfig = SchemaRegistryConfig.builder().config(stringMap("schema.registry.url", "http://sr:8081")).build();
        final var notationConfig = NotationConfig.builder().type(NotationType.CONFLUENT_AVRO).schemaRegistry("primary").build();

        final var merged = KSMLRunner.mergeNotationConfigs(notationConfig, Map.of("primary", srConfig));

        assertThat(merged).containsEntry("schema.registry.url", "http://sr:8081");
    }

    @Test
    @DisplayName("A missing schema registry reference is ignored and yields no config")
    void mergeIgnoresUnknownSchemaRegistry() {
        final var notationConfig = NotationConfig.builder().type(NotationType.CONFLUENT_AVRO).schemaRegistry("does-not-exist").build();

        // schemaRegistries map does not contain the referenced name -> warn branch, empty result.
        assertThat(KSMLRunner.mergeNotationConfigs(notationConfig, Map.of())).isEmpty();
    }

    @Test
    @DisplayName("A schema registry entry without config contributes nothing")
    void mergeHandlesRegistryWithoutConfig() {
        final var srConfig = SchemaRegistryConfig.builder().config(null).build();
        final var notationConfig = NotationConfig.builder().type(NotationType.CONFLUENT_AVRO).schemaRegistry("primary").build();

        assertThat(KSMLRunner.mergeNotationConfigs(notationConfig, Map.of("primary", srConfig))).isEmpty();
    }

    @Test
    @DisplayName("Notation-level config is merged on top of the schema registry config")
    void mergeNotationConfigOverridesRegistryConfig() {
        final var srConfig = SchemaRegistryConfig.builder()
                .config(stringMap("shared.key", "from-registry"))
                .build();
        final var notationConfig = NotationConfig.builder()
                .type(NotationType.CONFLUENT_AVRO)
                .schemaRegistry("primary")
                .config(stringMap("shared.key", "from-notation"))
                .build();

        final var merged = KSMLRunner.mergeNotationConfigs(notationConfig, Map.of("primary", srConfig));

        // The notation's own config is applied last, so it wins on key collisions.
        assertThat(merged).containsEntry("shared.key", "from-notation");
    }

    // ---- splitDefinitions ----------------------------------------------------------------------

    private static TopologyDefinition definitionWith(boolean hasProducers, boolean hasPipelines) {
        final var def = mock(TopologyDefinition.class);
        when(def.producers()).thenReturn(hasProducers ? Map.of("p", mock(ProducerDefinition.class)) : Map.of());
        when(def.pipelines()).thenReturn(hasPipelines ? Map.of("l", mock(PipelineDefinition.class)) : Map.of());
        return def;
    }

    @Test
    @DisplayName("A definition is routed to producers and/or pipelines based on its content")
    void splitRoutesDefinitionsByContent() {
        final var producerOnly = definitionWith(true, false);
        final var pipelineOnly = definitionWith(false, true);
        final var both = definitionWith(true, true);

        final var split = KSMLRunner.splitDefinitions(
                Map.of("producerOnly", producerOnly, "pipelineOnly", pipelineOnly, "both", both),
                true, true);

        assertThat(split.producers()).containsOnlyKeys("producerOnly", "both");
        assertThat(split.pipelines()).containsOnlyKeys("pipelineOnly", "both");
    }

    @Test
    @DisplayName("Disabling producers drops producer definitions but keeps pipelines")
    void splitHonoursDisabledProducers() {
        final var both = definitionWith(true, true);

        final var split = KSMLRunner.splitDefinitions(Map.of("both", both), false, true);

        assertThat(split.producers()).isEmpty();
        assertThat(split.pipelines()).containsOnlyKeys("both");
    }

    @Test
    @DisplayName("Disabling pipelines drops pipeline definitions but keeps producers")
    void splitHonoursDisabledPipelines() {
        final var both = definitionWith(true, true);

        final var split = KSMLRunner.splitDefinitions(Map.of("both", both), true, false);

        assertThat(split.producers()).containsOnlyKeys("both");
        assertThat(split.pipelines()).isEmpty();
    }

    @Test
    @DisplayName("Splitting an empty definition set yields two empty maps")
    void splitEmptyDefinitions() {
        final var split = KSMLRunner.splitDefinitions(Map.of(), true, true);

        assertThat(split.producers()).isEmpty();
        assertThat(split.pipelines()).isEmpty();
    }

    // ---- validateDefinitions -------------------------------------------------------------------

    @Test
    @DisplayName("validateDefinitions rejects a null or empty definition set")
    void validateDefinitionsRejectsEmpty() {
        assertThatThrownBy(() -> KSMLRunner.validateDefinitions(null)).isInstanceOf(ConfigException.class);
        assertThatThrownBy(() -> KSMLRunner.validateDefinitions(Map.of())).isInstanceOf(ConfigException.class);
    }

    @Test
    @DisplayName("validateDefinitions accepts a non-empty definition set")
    void validateDefinitionsAcceptsNonEmpty() {
        assertThatCode(() -> KSMLRunner.validateDefinitions(Map.of("ns", new Object()))).doesNotThrowAnyException();
    }

    // ---- registerNotations ---------------------------------------------------------------------

    @Test
    @DisplayName("registerNotations registers the built-in notations and the AVRO fallback when none are configured")
    void registerNotationsRegistersDefaultsAndAvroFallback() {
        final var ksmlConfig = new KSMLConfig(); // no notation overrides configured

        KSMLRunner.registerNotations(ksmlConfig, Map.of());

        final var library = ExecutionContext.INSTANCE.notationLibrary();
        assertThat(library.getIfExists(JsonNotation.NOTATION_NAME)).as("json default").isNotNull();
        assertThat(library.getIfExists(BinaryNotation.NOTATION_NAME)).as("binary default").isNotNull();
        // With no notations configured, the Confluent AVRO fallback is registered.
        assertThat(library.getIfExists("avro")).as("avro fallback").isNotNull();
    }

    @Test
    @DisplayName("registerNotations registers a configured notation override under its name")
    void registerNotationsRegistersConfiguredOverride() {
        final var notations = new KSMLConfig.NotationMap();
        notations.add("myJson", NotationConfig.builder().type(NotationType.JSON).build());
        final var ksmlConfig = new KSMLConfig();
        ksmlConfig.notations(notations);

        KSMLRunner.registerNotations(ksmlConfig, Map.of());

        assertThat(ExecutionContext.INSTANCE.notationLibrary().getIfExists("myJson")).isNotNull();
    }

    @Test
    @DisplayName("registerNotations skips a notation override whose type is missing")
    void registerNotationsSkipsOverrideWithoutType() {
        final var notations = new KSMLConfig.NotationMap();
        notations.add("incomplete", NotationConfig.builder().type(null).build()); // no type -> incomplete
        final var ksmlConfig = new KSMLConfig();
        ksmlConfig.notations(notations);

        // The incomplete entry is logged and skipped; no exception, and it is not registered.
        assertThatCode(() -> KSMLRunner.registerNotations(ksmlConfig, Map.of())).doesNotThrowAnyException();
        assertThat(ExecutionContext.INSTANCE.notationLibrary().getIfExists("incomplete")).isNull();
    }

    @Test
    @DisplayName("registerNotations gives a notation its entry name and its settings")
    void registerNotationsPassesEntryNameAndSettings() {
        final var notations = new KSMLConfig.NotationMap();
        notations.add("protobuf_two", NotationConfig.builder()
                .type(NotationType.APICURIO_PROTOBUF)
                .extraFields(NotationConfig.ExtraFields.FAIL)
                .build());
        final var ksmlConfig = new KSMLConfig();
        ksmlConfig.notations(notations);

        KSMLRunner.registerNotations(ksmlConfig, Map.of());

        final var notation = ExecutionContext.INSTANCE.notationLibrary().getIfExists("protobuf_two");
        assertThat(notation.name()).isEqualTo("apicurio_protobuf");
        assertThat(notation.entryName()).isEqualTo("protobuf_two");
        assertThat(((BaseNotation) notation).context().settings()).containsExactly(Map.entry(NotationSettings.EXTRA_FIELDS, "fail"));
    }

    @Test
    @DisplayName("registerNotations stops at a setting that the notation type does not accept")
    void registerNotationsRefusesSettingOfOtherType() {
        final var notations = new KSMLConfig.NotationMap();
        notations.add("myJson", NotationConfig.builder()
                .type(NotationType.JSON)
                .wireFormat(NotationConfig.WireFormat.CONFLUENT)
                .build());
        final var ksmlConfig = new KSMLConfig();
        ksmlConfig.notations(notations);

        assertThatThrownBy(() -> KSMLRunner.registerNotations(ksmlConfig, Map.of()))
                .hasRootCauseInstanceOf(ConfigException.class)
                .hasMessageContaining("Notation 'myJson' of type 'json' does not accept the setting 'wireFormat'");
    }

    @Test
    @DisplayName("notationSettings lists only the settings that are set, by their name in the runner config")
    void notationSettingsListsSetValues() {
        assertThat(KSMLRunner.notationSettings(null)).isEmpty();
        assertThat(KSMLRunner.notationSettings(NotationConfig.builder().type(NotationType.JSON).build())).isEmpty();

        final var config = NotationConfig.builder()
                .type(NotationType.APICURIO_PROTOBUF)
                .wireFormat(NotationConfig.WireFormat.CONFLUENT)
                .extraFields(NotationConfig.ExtraFields.FAIL)
                .writerSchemaCheck(NotationConfig.WriterSchemaCheck.WARN)
                .build();
        assertThat(KSMLRunner.notationSettings(config)).isEqualTo(Map.of(
                NotationSettings.WIRE_FORMAT, "confluent",
                NotationSettings.EXTRA_FIELDS, "fail",
                NotationSettings.WRITER_SCHEMA_CHECK, "warn"));
    }

    @Test
    @DisplayName("checkNotationSettings names the settings that the type accepts")
    void checkNotationSettingsNamesAcceptedSettings() {
        final var settings = Map.of(NotationSettings.WIRE_FORMAT, "confluent");
        final var accepted = Set.of(NotationSettings.WRITER_SCHEMA_CHECK, NotationSettings.EXTRA_FIELDS);

        assertThatCode(() -> KSMLRunner.checkNotationSettings("pb", "apicurio_protobuf", settings, Set.of(NotationSettings.WIRE_FORMAT)))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> KSMLRunner.checkNotationSettings("pb", "confluent_protobuf", settings, accepted))
                .hasRootCauseInstanceOf(ConfigException.class)
                .hasMessageStartingWith("Notation 'pb' of type 'confluent_protobuf' does not accept the setting 'wireFormat'.")
                .hasMessageEndingWith("Remove wireFormat from this notation");
        final var extraFields = Map.of(NotationSettings.EXTRA_FIELDS, "drop");
        assertThatThrownBy(() -> KSMLRunner.checkNotationSettings("pb", "csv", extraFields, Set.of()))
                .hasMessageEndingWith("Settings this type accepts: none");
    }

    // ---- wrapSerde -----------------------------------------------------------------------------

    @Test
    @DisplayName("wrapSerde wraps a serde in resolving (de)serializers")
    void wrapSerdeWrapsInResolvingSerdes() {
        final var wrapped = KSMLRunner.wrapSerde(Serdes.String(), Map.of("bootstrap.servers", "localhost:9092"));

        assertThat(wrapped.serializer()).isInstanceOf(ResolvingSerializer.class);
        assertThat(wrapped.deserializer()).isInstanceOf(ResolvingDeserializer.class);
    }

    // ---- parseDefinitions ----------------------------------------------------------------------

    @Test
    @DisplayName("parseDefinitions parses each raw definition into a TopologyDefinition")
    void parseDefinitionsParsesEachNamespace() throws Exception {
        final JsonNode definition = YAMLObjectMapper.INSTANCE.readValue(
                """
                streams:
                  some_stream:
                    topic: some_topic
                    keyType: string
                    valueType: string
                """, JsonNode.class);

        final var parsed = KSMLRunner.parseDefinitions(Map.of("ns", definition));

        assertThat(parsed).containsKey("ns");
        assertThat(parsed.get("ns")).isNotNull();
    }

    // ---- stopRunnersQuietly --------------------------------------------------------------------

    @Test
    @DisplayName("stopRunnersQuietly stops both runners when present")
    void stopRunnersQuietlyStopsBoth() {
        final var producer = mock(Runner.class);
        final var streams = mock(Runner.class);

        KSMLRunner.stopRunnersQuietly(producer, streams);

        verify(producer).stop();
        verify(streams).stop();
    }

    @Test
    @DisplayName("stopRunnersQuietly tolerates a null runner and a failing stop")
    void stopRunnersQuietlyToleratesNullAndExceptions() {
        final var failing = mock(Runner.class);
        doThrow(new RuntimeException("stop failed")).when(failing).stop();

        // Null streams must not NPE, and an exception from stop() must be swallowed.
        assertThatCode(() -> KSMLRunner.stopRunnersQuietly(failing, null)).doesNotThrowAnyException();
        verify(failing).stop();
    }

    // ---- shutdownRunners -----------------------------------------------------------------------

    @Test
    @DisplayName("shutdownRunners stops both runners and waits until they have finished")
    void shutdownRunnersWaitsForRunners() {
        final var producer = mock(Runner.class);
        final var streams = mock(Runner.class);
        final var runnersDone = new CompletableFuture<Void>();
        // The runners finish some time after being stopped, for example while Kafka Streams commits and closes
        CompletableFuture.runAsync(() -> runnersDone.complete(null), CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS));

        KSMLRunner.shutdownRunners(producer, streams, runnersDone, Duration.ofSeconds(10));

        verify(producer).stop();
        verify(streams).stop();
        // If the hook returns before the runners are done, the JVM exits before Kafka Streams is closed
        assertThat(runnersDone).as("shutdownRunners must not return before the runners have finished").isDone();
    }

    @Test
    @DisplayName("shutdownRunners gives up waiting after the timeout")
    void shutdownRunnersGivesUpAfterTimeout() {
        final var streams = mock(Runner.class);
        final var neverDone = new CompletableFuture<Void>();

        final var start = System.nanoTime();
        assertTimeoutPreemptively(Duration.ofSeconds(5),
                () -> KSMLRunner.shutdownRunners(null, streams, neverDone, Duration.ofMillis(200)));
        verify(streams).stop();
        // It must wait the full timeout, not return at once
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(200));
    }

    // ---- metricLabels --------------------------------------------------------------------------

    @Test
    @DisplayName("metricLabels takes the labels of the streams runner")
    void metricLabelsOfStreamsRunner() {
        final var streams = mock(KafkaStreamsRunner.class);
        final var labels = new StreamsMetricLabels("orders-app", null, ProcessorNodeLabels.EMPTY);
        when(streams.metricLabels()).thenReturn(labels);

        assertThat(KSMLRunner.metricLabels(streams, Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "other"))).isSameAs(labels);
    }

    @Test
    @DisplayName("metricLabels of an app with only producers takes application.id and client.id from the Kafka config")
    void metricLabelsWithoutPipelines() {
        assertThat(KSMLRunner.metricLabels(null, Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "orders-app", StreamsConfig.CLIENT_ID_CONFIG, "orders-pod-1")))
                .isEqualTo(new StreamsMetricLabels("orders-app", "orders-pod-1", ProcessorNodeLabels.EMPTY));
        assertThat(KSMLRunner.metricLabels(null, Map.of(StreamsConfig.APPLICATION_ID_CONFIG, "orders-app")))
                .isEqualTo(new StreamsMetricLabels("orders-app", null, ProcessorNodeLabels.EMPTY));
    }

    // ---- runRunners ----------------------------------------------------------------------------

    @Test
    @DisplayName("runRunners propagates a streams runner failure and shuts down its runner threads")
    void runRunnersShutsDownRunnerThreadsOnFailure() {
        final var streams = mock(KafkaStreamsRunner.class);
        final var runnerThread = new AtomicReference<Thread>();
        doAnswer(_ -> {
            runnerThread.set(Thread.currentThread());
            throw new RunnerException("Kafka Streams is in a failed state");
        }).when(streams).run();

        assertThatThrownBy(() -> KSMLRunner.runRunners(null, streams, null, new PrometheusConfig(), StreamsMetricLabels.EMPTY, Duration.ZERO))
                .hasRootCauseInstanceOf(RunnerException.class);

        // A lingering non-daemon runner thread keeps the JVM alive after a failure
        assertThat(runnerThread.get()).isNotNull();
        Awaitility.await("runner thread terminates")
                .atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(runnerThread.get().isAlive()).isFalse());
    }

    // ---- stopOtherOnFailure --------------------------------------------------------------------

    @Test
    @DisplayName("stopOtherOnFailure stops the other runner when a failure occurred")
    void stopOtherOnFailureStopsOther() {
        final var other = mock(Runner.class);

        KSMLRunner.stopOtherOnFailure(new RuntimeException("boom"), "Producer failed", other);

        verify(other).stop();
    }

    @Test
    @DisplayName("stopOtherOnFailure does nothing on success")
    void stopOtherOnFailureNoopOnSuccess() {
        final var other = mock(Runner.class);

        KSMLRunner.stopOtherOnFailure(null, "Producer failed", other);

        verify(other, never()).stop();
    }

    @Test
    @DisplayName("stopOtherOnFailure tolerates a null other runner on failure")
    void stopOtherOnFailureToleratesNullOther() {
        assertThatCode(() -> KSMLRunner.stopOtherOnFailure(new RuntimeException("boom"), "Producer failed", null))
                .doesNotThrowAnyException();
    }

    // ---- runner / rest-server factories --------------------------------------------------------

    @Test
    @DisplayName("createProducerRunner returns null when there are no producer definitions")
    void createProducerRunnerNullWhenEmpty() {
        assertThat(KSMLRunner.createProducerRunner(Map.of(), Map.of(), new KSMLConfig())).isNull();
    }

    @Test
    @DisplayName("createProducerRunner builds a runner when producer definitions are present")
    void createProducerRunnerBuildsRunner() {
        final var definitions = Map.of("ns", mock(TopologyDefinition.class));

        final var runner = KSMLRunner.createProducerRunner(definitions, Map.of(), new KSMLConfig());

        assertThat(runner).isNotNull();
        assertThat(runner.getState()).isEqualTo(Runner.State.CREATED);
    }

    @Test
    @DisplayName("createStreamsRunner returns null when there are no pipeline definitions")
    void createStreamsRunnerNullWhenEmpty() {
        assertThat(KSMLRunner.createStreamsRunner(Map.of(), Map.of(), new KSMLConfig())).isNull();
    }

    @Test
    @DisplayName("createStreamsRunner gives the Kafka config to the runner")
    void createStreamsRunnerUsesGivenKafkaConfig() {
        final var definitions = Map.of("ns", mock(TopologyDefinition.class));
        final var kafkaConfig = Map.of("bootstrap.servers", "localhost:9092");
        final var ksmlConfig = new KSMLConfig();

        // The config has no application.id, so the runner can only fail on it when it got this config
        assertThatThrownBy(() -> KSMLRunner.createStreamsRunner(definitions, kafkaConfig, ksmlConfig))
                .isInstanceOf(org.apache.kafka.common.config.ConfigException.class)
                .hasMessageContaining("application.id");
    }

    @Test
    @DisplayName("createRestServer returns null when the application server is disabled")
    void createRestServerNullWhenDisabled() {
        // A default ApplicationServerConfig is disabled, so no server is started.
        assertThat(KSMLRunner.createRestServer(new ApplicationServerConfig())).isNull();
    }

    // ---- setupErrorHandling --------------------------------------------------------------------

    private static ErrorHandler reflectHandler(String fieldName) throws Exception {
        final Field field = ExecutionContext.INSTANCE.errorHandling().getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return (ErrorHandler) field.get(ExecutionContext.INSTANCE.errorHandling());
    }

    @Test
    @DisplayName("A null error-handling config leaves the handlers untouched")
    void setupErrorHandlingToleratesNull() {
        assertThatCode(() -> KSMLRunner.setupErrorHandling(null, null)).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("Error handling wires consume, produce and process handlers with their default loggers")
    void setupErrorHandlingWiresAllChannels() throws Exception {
        KSMLRunner.setupErrorHandling(new ErrorHandlingConfig(), null);

        // All three channels are wired from the config, each with its documented default logger name.
        assertThat(reflectHandler("consumeHandler").loggerName()).isEqualTo("ConsumeError");
        assertThat(reflectHandler("produceHandler").loggerName()).isEqualTo("ProduceError");
        assertThat(reflectHandler("processHandler").loggerName()).isEqualTo("ProcessError");
    }

    @Test
    @DisplayName("setupErrorHandling rejects retryOnFail configured on the consume channel")
    void setupErrorHandlingRejectsRetryOnConsume() {
        final var consume = new ErrorTypeHandlingConfig();
        consume.handler(Handler.RETRY);
        final var config = new ErrorHandlingConfig();
        config.consume(consume);

        assertThatThrownBy(() -> KSMLRunner.setupErrorHandling(config, null))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining("retryOnFail")
                .hasMessageContaining("consume");
    }

    @Test
    @DisplayName("setupErrorHandling rejects retryOnFail configured on the process channel")
    void setupErrorHandlingRejectsRetryOnProcess() {
        final var process = new ErrorTypeHandlingConfig();
        process.handler(Handler.RETRY);
        final var config = new ErrorHandlingConfig();
        config.process(process);

        assertThatThrownBy(() -> KSMLRunner.setupErrorHandling(config, null))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining("retryOnFail")
                .hasMessageContaining("process");
    }

    @Test
    @DisplayName("setupErrorHandling accepts retryOnFail configured on the produce channel")
    void setupErrorHandlingAcceptsRetryOnProduce() throws Exception {
        final var produce = new ErrorTypeHandlingConfig();
        produce.handler(Handler.RETRY);
        final var config = new ErrorHandlingConfig();
        config.produce(produce);

        assertThatCode(() -> KSMLRunner.setupErrorHandling(config, null)).doesNotThrowAnyException();
        assertThat(reflectHandler("produceHandler").handlerType()).isEqualTo(ErrorHandler.HandlerType.RETRY_ON_FAIL);
    }

    @Test
    @DisplayName("setupErrorHandling gives every error type the dead letter topic of the kafka config, unless it sets its own")
    void setupErrorHandlingUsesTheKafkaDeadLetterTopic() throws Exception {
        final var process = new ErrorTypeHandlingConfig();
        process.deadLetterTopic("process_errors");
        final var config = new ErrorHandlingConfig();
        config.process(process);

        KSMLRunner.setupErrorHandling(config, "dlq");

        assertThat(reflectHandler("consumeHandler").deadLetterTopic()).isEqualTo("dlq");
        assertThat(reflectHandler("produceHandler").deadLetterTopic()).isEqualTo("dlq");
        assertThat(reflectHandler("processHandler").deadLetterTopic()).isEqualTo("process_errors");
    }
}
