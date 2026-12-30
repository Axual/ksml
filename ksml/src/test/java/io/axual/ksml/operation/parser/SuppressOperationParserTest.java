package io.axual.ksml.operation.parser;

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

import io.axual.ksml.exception.ParseException;
import io.axual.ksml.generator.TopologyResources;
import io.axual.ksml.parser.FieldParsers;
import org.apache.kafka.streams.kstream.internals.suppress.BufferConfigInternal;
import org.apache.kafka.streams.kstream.internals.suppress.BufferFullStrategy;
import org.apache.kafka.streams.kstream.internals.suppress.FinalResultsSuppressionBuilder;
import org.apache.kafka.streams.kstream.internals.suppress.SuppressedInternal;
import org.assertj.core.util.introspection.PropertyOrFieldSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static io.axual.ksml.dsl.KSMLDSL.Operations;
import static io.axual.ksml.operation.parser.OperationParserTestSupport.nodeOf;
import static io.axual.ksml.operation.parser.OperationParserTestSupport.registerNotations;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SuppressOperationParserTest {
    private static final String SHUTDOWN = Operations.Suppress.BUFFER_FULL_STRATEGY_SHUTDOWN;
    private static final String EMIT = Operations.Suppress.BUFFER_FULL_STRATEGY_EMIT;
    private static final String TIME_LIMIT = "suppressed";
    private static final String WINDOW_CLOSES = "suppressedWindowed";

    private final TopologyResources resources = new TopologyResources("test");

    @BeforeEach
    void setUp() {
        registerNotations();
    }

    // Parses the YAML like a pipeline step and returns the buffer config that goes to Kafka Streams.
    // field is TIME_LIMIT for until: timeLimit and WINDOW_CLOSES for until: windowCloses.
    private BufferConfigInternal<?> bufferConfig(String yaml, String field) throws Exception {
        final var op = new SuppressOperationParser(resources).parser().parse(nodeOf(yaml));
        final var suppressed = PropertyOrFieldSupport.EXTRACTION.getValueOf(field, op);
        // until: windowCloses gives a builder; Kafka Streams builds it with the window grace period
        if (suppressed instanceof FinalResultsSuppressionBuilder<?> builder) {
            return builder.buildFinalResultsSuppression(Duration.ZERO).bufferConfig();
        }
        return ((SuppressedInternal<?>) suppressed).bufferConfig();
    }

    @Test
    @DisplayName("timeLimit with maxBytes, maxRecords and shutdownWhenFull gives a buffer that shuts down when full (F10)")
    void timeLimitShutdownWhenFull() throws Exception {
        final var config = bufferConfig("until: timeLimit\nduration: 10s\nmaxBytes: 1000\nmaxRecords: 1\nbufferFullStrategy: shutdownWhenFull", TIME_LIMIT);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(1L);
        assertThat(config.maxBytes()).isEqualTo(1000L);
    }

    @Test
    @DisplayName("timeLimit with maxBytes, maxRecords and emitEarlyWhenFull gives a buffer that emits early")
    void timeLimitEmitEarlyWhenFull() throws Exception {
        final var config = bufferConfig("until: timeLimit\nduration: 10s\nmaxBytes: \"2000\"\nmaxRecords: \"20\"\nbufferFullStrategy: emitEarlyWhenFull", TIME_LIMIT);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.EMIT);
        assertThat(config.maxRecords()).isEqualTo(20L);
        assertThat(config.maxBytes()).isEqualTo(2000L);
    }

    @Test
    @DisplayName("timeLimit with a limit and no strategy keeps the Kafka Streams default of emitting early")
    void timeLimitDefaultStrategy() throws Exception {
        final var config = bufferConfig("until: timeLimit\nduration: 10s\nmaxRecords: 5", TIME_LIMIT);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.EMIT);
        assertThat(config.maxRecords()).isEqualTo(5L);
        assertThat(config.maxBytes()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    @DisplayName("timeLimit without strategy and limits gives an unbounded buffer, as before")
    void timeLimitWithoutStrategyAndLimits() throws Exception {
        final var config = bufferConfig("until: timeLimit\nduration: 10s", TIME_LIMIT);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(Long.MAX_VALUE);
        assertThat(config.maxBytes()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    @DisplayName("timeLimit with shutdownWhenFull and no limits gives an unbounded buffer")
    void timeLimitShutdownWithoutLimits() throws Exception {
        final var config = bufferConfig("until: timeLimit\nduration: 10s\nbufferFullStrategy: shutdownWhenFull", TIME_LIMIT);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(Long.MAX_VALUE);
        assertThat(config.maxBytes()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    @DisplayName("timeLimit with emitEarlyWhenFull and no limits is rejected")
    void timeLimitEmitWithoutLimits() throws Exception {
        final var parser = new SuppressOperationParser(resources).parser();
        final var node = nodeOf("until: timeLimit\nduration: 10s\nbufferFullStrategy: emitEarlyWhenFull");
        assertThatThrownBy(() -> parser.parse(node))
                .hasMessageContaining(EMIT)
                .hasMessageContaining("maxBytes");
    }

    @Test
    @DisplayName("windowCloses with maxBytes and maxRecords gives a buffer that shuts down when full")
    void windowClosesWithLimits() throws Exception {
        final var config = bufferConfig("until: windowCloses\nmaxBytes: 500\nmaxRecords: 3\nbufferFullStrategy: shutdownWhenFull", WINDOW_CLOSES);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(3L);
        assertThat(config.maxBytes()).isEqualTo(500L);
    }

    @Test
    @DisplayName("windowCloses without limits gives an unbounded buffer")
    void windowClosesWithoutLimits() throws Exception {
        final var config = bufferConfig("until: windowCloses", WINDOW_CLOSES);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(Long.MAX_VALUE);
        assertThat(config.maxBytes()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    @DisplayName("a windowCloses definition with emitEarlyWhenFull is rejected by the parser")
    void parserRejectsWindowClosesEmitEarly() throws Exception {
        final var parser = new SuppressOperationParser(resources).parser();
        final var node = nodeOf("until: windowCloses\nmaxRecords: 3\nbufferFullStrategy: emitEarlyWhenFull");
        assertThatThrownBy(() -> parser.parse(node))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining(EMIT)
                .hasMessageContaining("valid values are: " + SHUTDOWN);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "until: timeLimit\nduration: 10s\nmaxBytes: -1",
            "until: timeLimit\nduration: 10s\nmaxRecords: -1",
            "until: windowCloses\nmaxBytes: -1",
            "until: windowCloses\nmaxRecords: -1"})
    @DisplayName("a negative limit is rejected")
    void negativeLimitRejected(String yaml) throws Exception {
        final var parser = new SuppressOperationParser(resources).parser();
        final var node = nodeOf(yaml);
        assertThatThrownBy(() -> parser.parse(node))
                .hasMessageContaining("must not be negative");
    }

    @ParameterizedTest
    @ValueSource(strings = {"maxRecords: 100", "maxRecords: \"100\""})
    @DisplayName("maxRecords accepts a number and a string")
    void parsesLimitAsNumberOrString(String yaml) throws Exception {
        assertThat(FieldParsers.longOrStringField("maxRecords", "doc").parse(nodeOf(yaml))).isEqualTo(100L);
    }

    @Test
    @DisplayName("a maxRecords value that is not a whole number is rejected")
    void rejectsNonNumericLimit() throws Exception {
        final var parser = new SuppressOperationParser(resources).parser();
        final var node = nodeOf("until: timeLimit\nduration: 10s\nmaxRecords: abc");
        assertThatThrownBy(() -> parser.parse(node))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("maxRecords");
    }

    @ParameterizedTest
    @ValueSource(strings = {"maxRecords: 99999999999999999999", "maxRecords: {a: 1}"})
    @DisplayName("a maxRecords value that can not be read is rejected")
    void rejectsUnreadableLimit(String limit) throws Exception {
        final var parser = new SuppressOperationParser(resources).parser();
        final var node = nodeOf("until: timeLimit\nduration: 10s\n" + limit);
        assertThatThrownBy(() -> parser.parse(node))
                .isInstanceOf(ParseException.class)
                .hasMessageContaining("maxRecords");
    }

    @ParameterizedTest
    @ValueSource(strings = {"maxRecords: null", "maxRecords:"})
    @DisplayName("a null maxRecords means no limit")
    void nullLimitMeansNoLimit(String yaml) throws Exception {
        assertThat(FieldParsers.longOrStringField("maxRecords", "doc").parse(nodeOf(yaml))).isNull();
    }
}
