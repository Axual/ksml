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
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.client.RegistryVersionCoordinates;
import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import io.axual.ksml.data.notation.NotationContext;
import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.execution.ErrorHandler;
import io.axual.ksml.execution.ExecutionContext;
import io.axual.ksml.metric.KsmlTagEnricher;
import io.axual.ksml.metric.MetricName;
import io.axual.ksml.metric.MetricTags;
import io.axual.ksml.metric.MetricsRegistry;
import io.axual.ksml.runner.notation.MetricsRegistryNotationMetrics;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static io.axual.ksml.data.notation.protobuf.ProtobufSerde.ERRORS_METRIC;
import static io.axual.ksml.data.notation.protobuf.ProtobufSerde.NO_TOPIC;
import static io.axual.ksml.data.notation.protobuf.ProtobufSerde.REASON_HEADER;
import static io.axual.ksml.data.notation.protobuf.ProtobufSerde.REASON_PARSE;
import static io.axual.ksml.data.notation.protobuf.ProtobufSerde.REASON_REGISTRY;
import static io.axual.ksml.data.notation.protobuf.ProtobufWriteException.REASON_EXTRA_FIELD;
import static io.axual.ksml.data.notation.protobuf.ProtobufWriteException.REASON_VALUE;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.STOP_ON_FAIL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Runs Protobuf records that fail for each reason of {@code ksml_protobuf_errors_total} through Kafka Streams, with the
 * Kafka Streams config that {@link KafkaStreamsRunner} builds, to check that {@code errorHandling.consume} and
 * {@code errorHandling.produce} are followed.
 */
class ProtobufErrorHandlingTest {
    private static final String CONSUME_LOGGER = "ConsumeError";
    private static final String PRODUCE_LOGGER = "ProduceError";
    private static final String READ_IN = "pb_read_in";
    private static final String READ_OUT = "pb_read_out";
    private static final String WRITE_IN = "pb_write_in";
    private static final String WRITE_OUT = "pb_write_out";
    private static final String PROTO = """
            syntax = "proto3";
            package handling;
            message Sensor { string id = 1; int64 value = 2; }
            """;
    private static final StructType TYPE = new StructType(new ProtobufDescriptorSchemaMapper()
            .toDataSchema(ProtoFileParser.parse(Map.of("sensor.proto", PROTO), "sensor.proto").findMessageTypeByName("Sensor")));

    @TempDir
    Path stateDirectory;

    private final ListAppender<ILoggingEvent> consumeLog = new ListAppender<>();
    private final ListAppender<ILoggingEvent> produceLog = new ListAppender<>();
    private final List<Map<String, String>> counted = new ArrayList<>();
    private final RegistryClientFacade registry = mock();

    @BeforeEach
    void setUp() {
        when(registry.createSchema(any(), any(), any(), any(), any(), anyBoolean(), any(), any()))
                .thenReturn(RegistryVersionCoordinates.create(1L, 10001L, null, WRITE_OUT + "-value", null));
        consumeLog.start();
        produceLog.start();
        ((Logger) LoggerFactory.getLogger(CONSUME_LOGGER)).addAppender(consumeLog);
        ((Logger) LoggerFactory.getLogger(PRODUCE_LOGGER)).addAppender(produceLog);
        setProcessHandler(STOP_ON_FAIL);
    }

    @AfterEach
    void restore() {
        ((Logger) LoggerFactory.getLogger(CONSUME_LOGGER)).detachAppender(consumeLog);
        ((Logger) LoggerFactory.getLogger(PRODUCE_LOGGER)).detachAppender(produceLog);
        setConsumeHandler(STOP_ON_FAIL);
        setProduceHandler(CONTINUE_ON_FAIL);
        setProcessHandler(STOP_ON_FAIL);
    }

    private static void setConsumeHandler(ErrorHandler.HandlerType type) {
        ExecutionContext.INSTANCE.errorHandling().setConsumeHandler(new ErrorHandler(true, CONSUME_LOGGER, false, type));
    }

    private static void setProduceHandler(ErrorHandler.HandlerType type) {
        ExecutionContext.INSTANCE.errorHandling().setProduceHandler(new ErrorHandler(true, PRODUCE_LOGGER, false, type));
    }

    private static void setProcessHandler(ErrorHandler.HandlerType type) {
        ExecutionContext.INSTANCE.errorHandling().setProcessHandler(new ErrorHandler(true, "ProcessError", false, type));
    }

    private Serde<Object> valueSerde() {
        final NotationMetrics metrics = (name, tags) -> counted.add(tags);
        final var context = new NotationContext("my_protobuf", null, metrics, null, null, Map.of(SchemaResolverConfig.AUTO_REGISTER_ARTIFACT, "true"));
        return new ApicurioProtobufNotationProvider(registry).createNotation(context).serde(TYPE, false);
    }

    // The Kafka Streams config of the runner, so the test fails when the runner does not register the handlers
    private TopologyTestDriver driver(Topology topology) {
        final var config = KafkaStreamsRunner.Config.builder()
                .definitions(Map.of())
                .kafkaConfig(Map.of())
                .storageDirectory(stateDirectory.toString())
                .build();
        final var runner = new KafkaStreamsRunner(config, (_, _) -> mock(KafkaStreams.class), mock(KsmlTagEnricher.class));
        final var streamsConfig = runner.getStreamsConfig(Map.of(
                StreamsConfig.APPLICATION_ID_CONFIG, "protobuf-error-test",
                StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092"), stateDirectory.toString(), null);
        final var props = new Properties();
        props.putAll(streamsConfig);
        return new TopologyTestDriver(topology, props);
    }

    private TopologyTestDriver readDriver() {
        final var builder = new StreamsBuilder();
        builder.stream(READ_IN, Consumed.with(Serdes.String(), valueSerde()))
                .mapValues(value -> ((DataString) ((DataStruct) value).get("id")).value())
                .to(READ_OUT, Produced.with(Serdes.String(), Serdes.String()));
        return driver(builder.build());
    }

    private TopologyTestDriver writeDriver() {
        final var builder = new StreamsBuilder();
        builder.stream(WRITE_IN, Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(ProtobufErrorHandlingTest::sensor)
                .to(WRITE_OUT, Produced.with(Serdes.String(), valueSerde()));
        return driver(builder.build());
    }

    // A sensor with the given id, or a struct that fails to write for the given reason
    private static Object sensor(String id) {
        final var result = new DataStruct(TYPE.schema());
        switch (id) {
            case REASON_VALUE -> result.put("value", new DataString("seven"));
            case REASON_EXTRA_FIELD -> result.put("idd", new DataString("typo"));
            default -> {
                result.put("id", new DataString(id));
                result.put("value", new DataLong(1L));
            }
        }
        return result;
    }

    private byte[] goodRecord(String id) {
        return valueSerde().serializer().serialize(READ_IN, sensor(id));
    }

    private byte[] badRecord(String reason) {
        if (REASON_HEADER.equals(reason)) return new byte[]{0x0a, 0x02, 0x73, 0x31};
        // Field 1 as a string of length 5 with only 1 byte, after a good message
        final var good = goodRecord("bad");
        final var result = new byte[good.length + 3];
        System.arraycopy(good, 0, result, 0, good.length);
        result[good.length] = 0x0a;
        result[good.length + 1] = 0x05;
        result[good.length + 2] = 0x41;
        return result;
    }

    private List<String> writtenIds(TopologyTestDriver driver) {
        final var deserializer = valueSerde().deserializer();
        return driver.createOutputTopic(WRITE_OUT, new StringDeserializer(), new ByteArrayDeserializer()).readValuesToList().stream()
                .map(bytes -> ((DataString) ((DataStruct) deserializer.deserialize(WRITE_OUT, bytes)).get("id")).value())
                .toList();
    }

    private static long logLines(ListAppender<ILoggingEvent> log, String start) {
        return log.list.stream().filter(event -> event.getFormattedMessage().startsWith(start)).count();
    }

    private static Map<String, String> tags(String topic, String direction, String reason) {
        return Map.of("topic", topic, "direction", direction, "reason", reason);
    }

    @ParameterizedTest(name = "reason {0}")
    @ValueSource(strings = {REASON_HEADER, REASON_PARSE})
    @DisplayName("with continueOnFail for consume, a Protobuf record that can not be read is logged, counted and skipped")
    void readErrorWithContinueOnFailSkipsRecord(String reason) {
        setConsumeHandler(CONTINUE_ON_FAIL);
        final var bad = badRecord(reason);
        try (var driver = readDriver()) {
            final var input = driver.createInputTopic(READ_IN, new StringSerializer(), new ByteArraySerializer());
            final var output = driver.createOutputTopic(READ_OUT, new StringDeserializer(), new StringDeserializer());

            input.pipeInput("k1", goodRecord("s1"));
            input.pipeInput("k2", bad);
            input.pipeInput("k3", goodRecord("s3"));

            assertThat(output.readValuesToList()).containsExactly("s1", "s3");
        }
        assertThat(counted).containsExactly(tags(READ_IN, "read", reason));
        assertThat(logLines(consumeLog, "Deserialization error")).isEqualTo(1);
    }

    @ParameterizedTest(name = "reason {0}")
    @ValueSource(strings = {REASON_HEADER, REASON_PARSE})
    @DisplayName("with stopOnFail for consume, a Protobuf record that can not be read is logged, counted and stops processing")
    void readErrorWithStopOnFailStops(String reason) {
        setConsumeHandler(STOP_ON_FAIL);
        final var bad = badRecord(reason);
        try (var driver = readDriver()) {
            final var input = driver.createInputTopic(READ_IN, new StringSerializer(), new ByteArraySerializer());
            input.pipeInput("k1", goodRecord("s1"));

            assertThatThrownBy(() -> input.pipeInput("k2", bad)).isInstanceOf(StreamsException.class);
        }
        assertThat(counted).containsExactly(tags(READ_IN, "read", reason));
        assertThat(logLines(consumeLog, "Deserialization error")).isEqualTo(1);
    }

    @ParameterizedTest(name = "reason {0}")
    @ValueSource(strings = {REASON_VALUE, REASON_EXTRA_FIELD})
    @DisplayName("with continueOnFail for produce, a Protobuf record that can not be written is logged, counted and skipped")
    void writeErrorWithContinueOnFailSkipsRecord(String reason) {
        setProduceHandler(CONTINUE_ON_FAIL);
        try (var driver = writeDriver()) {
            final var input = driver.createInputTopic(WRITE_IN, new StringSerializer(), new StringSerializer());

            input.pipeInput("k1", "s1");
            input.pipeInput("k2", reason);
            input.pipeInput("k3", "s3");

            assertThat(writtenIds(driver)).containsExactly("s1", "s3");
        }
        assertThat(counted).containsExactly(tags(WRITE_OUT, "write", reason));
        assertThat(logLines(produceLog, "Serialization error")).isEqualTo(1);
    }

    @ParameterizedTest(name = "reason {0}")
    @ValueSource(strings = {REASON_VALUE, REASON_EXTRA_FIELD})
    @DisplayName("with stopOnFail for produce, a Protobuf record that can not be written is logged, counted and stops processing")
    void writeErrorWithStopOnFailStops(String reason) {
        setProduceHandler(STOP_ON_FAIL);
        try (var driver = writeDriver()) {
            final var input = driver.createInputTopic(WRITE_IN, new StringSerializer(), new StringSerializer());
            input.pipeInput("k1", "s1");

            assertThatThrownBy(() -> input.pipeInput("k2", reason)).isInstanceOf(StreamsException.class);
        }
        assertThat(counted).containsExactly(tags(WRITE_OUT, "write", reason));
        assertThat(logLines(produceLog, "Serialization error")).isEqualTo(1);
    }

    private void failTheRegistry() {
        when(registry.createSchema(any(), any(), any(), any(), any(), anyBoolean(), any(), any()))
                .thenThrow(new UncheckedIOException(new ConnectException("Connection refused")));
    }

    @Test
    @DisplayName("with continueOnFail for produce, a registry error is logged and counted, and stops processing, because the record may be fine")
    void registryErrorWithContinueOnFailStops() {
        setProduceHandler(CONTINUE_ON_FAIL);
        failTheRegistry();
        try (var driver = writeDriver()) {
            final var input = driver.createInputTopic(WRITE_IN, new StringSerializer(), new StringSerializer());

            assertThatThrownBy(() -> input.pipeInput("k1", "s1")).isInstanceOf(StreamsException.class);
        }
        assertThat(counted).containsExactly(tags(WRITE_OUT, "write", REASON_REGISTRY));
        assertThat(logLines(produceLog, "Serialization error")).isEqualTo(1);
        assertThat(logLines(produceLog, "The error comes from the schema registry or the network")).isEqualTo(1);
    }

    @Test
    @DisplayName("with stopOnFail for produce, a registry error is logged, counted and stops processing")
    void registryErrorWithStopOnFailStops() {
        setProduceHandler(STOP_ON_FAIL);
        failTheRegistry();
        try (var driver = writeDriver()) {
            final var input = driver.createInputTopic(WRITE_IN, new StringSerializer(), new StringSerializer());

            assertThatThrownBy(() -> input.pipeInput("k1", "s1")).isInstanceOf(StreamsException.class);
        }
        assertThat(counted).containsExactly(tags(WRITE_OUT, "write", REASON_REGISTRY));
        assertThat(logLines(produceLog, "Serialization error")).isEqualTo(1);
    }

    @Test
    @DisplayName("a value that fails the Protobuf check of a function result gives the field error and is counted by the metrics of the runner, with the topic none")
    void resultCheckIsCountedInTheMetricsRegistry() {
        final var metricsRegistry = new MetricsRegistry();
        final var context = new NotationContext("my_protobuf", null, new MetricsRegistryNotationMetrics(metricsRegistry), null, null, Map.of());
        final var notation = new ApicurioProtobufNotationProvider(registry).createNotation(context);
        final var value = (DataStruct) sensor(REASON_VALUE);

        assertThatThrownBy(() -> notation.checkValue(TYPE, value))
                .hasMessageContaining("field 'value': can not write string to a field of type int64");
        final var tags = new MetricTags().append("direction", "write").append("reason", REASON_VALUE).append("topic", NO_TOPIC);
        final var counter = metricsRegistry.getCounter(new MetricName(ERRORS_METRIC, tags));
        assertThat(counter).isNotNull();
        assertThat(counter.getCount()).isEqualTo(1);
    }
}
