package io.axual.ksml.runner.backend;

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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.axual.ksml.TopologyGenerator;
import io.axual.ksml.data.notation.binary.BinaryNotation;
import io.axual.ksml.data.notation.json.JsonNotation;
import io.axual.ksml.definition.parser.TopologyDefinitionParser;
import io.axual.ksml.execution.ErrorHandler;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.generator.YAMLObjectMapper;
import io.axual.ksml.metric.KsmlTagEnricher;
import io.axual.ksml.parser.ParseNode;
import io.axual.ksml.type.UserType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.StreamsException;
import org.graalvm.home.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;

import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.STOP_ON_FAIL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Runs a KSML pipeline with a Python error through Kafka Streams, with the Kafka Streams config that
 * {@link KafkaStreamsRunner} builds, to check that {@code errorHandling.process} is followed.
 */
@EnabledIf(value = "isRunningOnGraalVM", disabledReason = "This test needs GraalVM to work")
class ProcessErrorHandlingTest {
    private static final String PROCESS_LOGGER = "ProcessError";
    private static final String STREAMS = """
            streams:
              input:
                topic: handler_in
                keyType: string
                valueType: json
            """;
    private static final String RATIO_DEFINITION = STREAMS + """
            pipelines:
              ratio:
                from: input
                via:
                  - type: mapValues
                    mapper:
                      expression: '{"ratio": value["amount"] // value["div"]}'
                      resultType: json
                to:
                  topic: handler_out
                  keyType: string
                  valueType: json
            """;
    private static final String PUNCTUATE_DEFINITION = STREAMS + """
            pipelines:
              failing_punctuator:
                from: input
                via:
                  - type: punctuate
                    interval: 1s
                    punctuationType: wallClockTime
                    punctuator:
                      code: raise ValueError("punctuator failed")
                to:
                  topic: handler_out
                  keyType: string
                  valueType: json
            """;

    @TempDir
    Path stateDirectory;

    private final ListAppender<ILoggingEvent> processLog = new ListAppender<>();

    static boolean isRunningOnGraalVM() {
        return Version.getCurrent().isRelease();
    }

    @BeforeAll
    static void registerNotations() {
        final var jsonNotation = new JsonNotation();
        ExecutionContext.INSTANCE.notationLibrary().register(UserType.DEFAULT_NOTATION, new BinaryNotation(jsonNotation::serde));
        ExecutionContext.INSTANCE.notationLibrary().register(JsonNotation.NOTATION_NAME, jsonNotation);
    }

    @BeforeEach
    void captureProcessLog() {
        processLog.start();
        ((Logger) LoggerFactory.getLogger(PROCESS_LOGGER)).addAppender(processLog);
    }

    @AfterEach
    void restore() {
        ((Logger) LoggerFactory.getLogger(PROCESS_LOGGER)).detachAppender(processLog);
        setProcessHandler(STOP_ON_FAIL);
    }

    private static void setProcessHandler(ErrorHandler.HandlerType type) {
        ExecutionContext.INSTANCE.errorHandling().setProcessHandler(new ErrorHandler(true, PROCESS_LOGGER, true, type));
    }

    private static Topology topology(String yaml) {
        final var definition = YAMLObjectMapper.INSTANCE.readValue(yaml, JsonNode.class);
        final var definitions = Map.of("definition", new TopologyDefinitionParser("test").parse(ParseNode.fromRoot(definition, "test")));
        return new TopologyGenerator("process-error-test", null, null).create(new StreamsBuilder(), definitions);
    }

    // The Kafka Streams config of the runner, so the test fails when the runner does not register the handler
    private TopologyTestDriver driver(String yaml) {
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(Map.of())
                .storageDirectory(stateDirectory.toString())
                .build();
        final var runner = new KafkaStreamsRunner(config, (_, _) -> mock(KafkaStreams.class), mock(KsmlTagEnricher.class));
        final var streamsConfig = runner.getStreamsConfig(Map.of(
                StreamsConfig.APPLICATION_ID_CONFIG, "process-error-test",
                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092"), stateDirectory.toString(), null);
        final var props = new Properties();
        props.putAll(streamsConfig);
        return new TopologyTestDriver(topology(yaml), props);
    }

    private long processErrorLogLines() {
        return processLog.list.stream()
                .filter(event -> event.getFormattedMessage().startsWith("Processing error"))
                .count();
    }

    @Test
    @DisplayName("with continueOnFail, a record whose Python function fails is logged and skipped, and the next records are processed")
    void continueOnFailSkipsRecord() {
        setProcessHandler(CONTINUE_ON_FAIL);
        try (var driver = driver(RATIO_DEFINITION)) {
            final var input = driver.createInputTopic("handler_in", new StringSerializer(), new StringSerializer());
            final var output = driver.createOutputTopic("handler_out", new StringDeserializer(), new StringDeserializer());

            input.pipeInput("k1", "{\"amount\": 10, \"div\": 2}");
            input.pipeInput("k2", "{\"amount\": 10, \"div\": 0}");
            input.pipeInput("k3", "{\"amount\": 9, \"div\": 3}");

            assertThat(output.readKeyValuesToList()).containsExactly(
                    KeyValue.pair("k1", "{\"ratio\":5}"),
                    KeyValue.pair("k3", "{\"ratio\":3}"));
            assertThat(processErrorLogLines()).isEqualTo(1);
            assertThat(processLog.list.getFirst().getFormattedMessage()).contains("key=(string)k2");
        }
    }

    @Test
    @DisplayName("with stopOnFail, a record whose Python function fails is logged and stops processing")
    void stopOnFailStops() {
        setProcessHandler(STOP_ON_FAIL);
        try (var driver = driver(RATIO_DEFINITION)) {
            final var input = driver.createInputTopic("handler_in", new StringSerializer(), new StringSerializer());
            input.pipeInput("k1", "{\"amount\": 10, \"div\": 2}");
            assertThatThrownBy(() -> input.pipeInput("k2", "{\"amount\": 10, \"div\": 0}"))
                    .isInstanceOf(StreamsException.class)
                    .hasStackTraceContaining("ZeroDivisionError");
            assertThat(processErrorLogLines()).isEqualTo(1);
        }
    }

    @Test
    @DisplayName("with continueOnFail, an error in a punctuator is logged, the records after it are processed and the next punctuation runs")
    void continueOnFailInPunctuator() {
        setProcessHandler(CONTINUE_ON_FAIL);
        try (var driver = driver(PUNCTUATE_DEFINITION)) {
            final var input = driver.createInputTopic("handler_in", new StringSerializer(), new StringSerializer());
            final var output = driver.createOutputTopic("handler_out", new StringDeserializer(), new StringDeserializer());

            input.pipeInput("k1", "{\"n\":1}");
            driver.advanceWallClockTime(Duration.ofSeconds(2));
            input.pipeInput("k2", "{\"n\":2}");
            driver.advanceWallClockTime(Duration.ofSeconds(2));

            assertThat(output.readKeyValuesToList()).extracting(kv -> kv.key).containsExactly("k1", "k2");
            // The punctuator keeps its schedule after an error
            assertThat(processErrorLogLines()).isEqualTo(2);
            assertThat(processLog.list.getFirst().getFormattedMessage()).contains("key=<no record>");
        }
    }

    @Test
    @DisplayName("with stopOnFail, an error in a punctuator is logged and stops processing")
    void stopOnFailInPunctuator() {
        setProcessHandler(STOP_ON_FAIL);
        try (var driver = driver(PUNCTUATE_DEFINITION)) {
            final var input = driver.createInputTopic("handler_in", new StringSerializer(), new StringSerializer());
            input.pipeInput("k1", "{\"n\":1}");
            final var twoSeconds = Duration.ofSeconds(2);
            assertThatThrownBy(() -> driver.advanceWallClockTime(twoSeconds))
                    .isInstanceOf(StreamsException.class)
                    .hasStackTraceContaining("punctuator failed");
            assertThat(processErrorLogLines()).isEqualTo(1);
        }
    }
}
