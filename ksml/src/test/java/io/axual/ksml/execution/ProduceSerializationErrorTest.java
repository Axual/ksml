package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static io.axual.ksml.execution.ErrorHandler.HandlerType.STOP_ON_FAIL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs a record that can not be serialized through Kafka Streams with {@link ExecutionErrorHandler}
 * as the production exception handler, as KSML configures it.
 */
class ProduceSerializationErrorTest {
    private static final String INPUT = "input";
    private static final String OUTPUT = "output";

    @BeforeEach
    void setHandlers() {
        setProcessHandler(STOP_ON_FAIL);
    }

    @AfterEach
    void restoreHandler() {
        setProduceHandler(CONTINUE_ON_FAIL);
        setProcessHandler(STOP_ON_FAIL);
    }

    private static void setProcessHandler(ErrorHandler.HandlerType type) {
        ExecutionContext.INSTANCE.errorHandling().setProcessHandler(new ErrorHandler(true, "ProcessError", false, type));
    }

    private static void setProduceHandler(ErrorHandler.HandlerType type) {
        ExecutionContext.INSTANCE.errorHandling().setProduceHandler(new ErrorHandler(true, "ProduceError", false, type));
    }

    // Fails for the value "bad", like an Avro serializer for a value that does not match the schema
    private static final class FailingSerializer implements Serializer<String> {
        @Override
        public byte[] serialize(String topic, String data) {
            if ("bad".equals(data)) throw new IllegalArgumentException("value does not match the schema");
            return new StringSerializer().serialize(topic, data);
        }
    }

    // The step before the sink makes Kafka Streams pass a failed write to the processing handler too
    private static TopologyTestDriver driver() {
        final var builder = new StreamsBuilder();
        builder.stream(INPUT, Consumed.with(Serdes.String(), Serdes.String()))
                .mapValues(value -> value)
                .to(OUTPUT, Produced.with(Serdes.String(), Serdes.serdeFrom(new FailingSerializer(), new StringDeserializer())));
        final var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "produce-serialization-error-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.PRODUCTION_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class);
        props.put(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_CLASS_CONFIG, ExecutionErrorHandler.class);
        return new TopologyTestDriver(builder.build(), props);
    }

    @Test
    @DisplayName("with continueOnFail, a record that can not be serialized is skipped and the next records are written")
    void continueOnFailSkipsRecord() {
        setProduceHandler(CONTINUE_ON_FAIL);
        try (var driver = driver()) {
            final var input = driver.createInputTopic(INPUT, new StringSerializer(), new StringSerializer());
            final var output = driver.createOutputTopic(OUTPUT, new StringDeserializer(), new StringDeserializer());

            input.pipeInput("k1", "good1");
            input.pipeInput("k2", "bad");
            input.pipeInput("k3", "good2");

            assertThat(output.readValuesToList()).containsExactly("good1", "good2");
        }
    }

    @Test
    @DisplayName("with stopOnFail, a record that can not be serialized stops processing")
    void stopOnFailStops() {
        setProduceHandler(STOP_ON_FAIL);
        try (var driver = driver()) {
            final var input = driver.createInputTopic(INPUT, new StringSerializer(), new StringSerializer());
            input.pipeInput("k1", "good1");
            assertThatThrownBy(() -> input.pipeInput("k2", "bad"))
                    .isInstanceOf(StreamsException.class)
                    .hasStackTraceContaining("value does not match the schema");
        }
    }

    @Test
    @DisplayName("with stopOnFail for produce, a record that can not be serialized stops processing, also with continueOnFail for process")
    void produceStopOnFailWinsOverProcessContinueOnFail() {
        setProduceHandler(STOP_ON_FAIL);
        setProcessHandler(CONTINUE_ON_FAIL);
        try (var driver = driver()) {
            final var input = driver.createInputTopic(INPUT, new StringSerializer(), new StringSerializer());
            input.pipeInput("k1", "good1");
            assertThatThrownBy(() -> input.pipeInput("k2", "bad"))
                    .isInstanceOf(StreamsException.class)
                    .hasStackTraceContaining("value does not match the schema");
        }
    }
}
