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
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.generator.TopologyResources;
import io.axual.ksml.parser.FieldParsers;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.internals.suppress.BufferConfigInternal;
import org.apache.kafka.streams.kstream.internals.suppress.BufferFullStrategy;
import org.apache.kafka.streams.kstream.internals.suppress.SuppressedInternal;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static io.axual.ksml.operation.parser.OperationParserTestSupport.nodeOf;
import static io.axual.ksml.operation.parser.OperationParserTestSupport.registerNotations;
import static io.axual.ksml.operation.parser.SuppressOperationParser.shutDownWhenFullBufferConfig;
import static io.axual.ksml.operation.parser.SuppressOperationParser.untilTimeLimit;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SuppressOperationParserTest {
    private static final String SHUTDOWN = "shutdownWhenFull";
    private static final String EMIT = "emitEarlyWhenFull";

    private final TopologyResources resources = new TopologyResources("test");

    @BeforeEach
    void setUp() {
        registerNotations();
    }

    private static final Duration DURATION = Duration.ofSeconds(10);

    private static BufferConfigInternal<?> internal(Suppressed.BufferConfig<?> config) {
        return (BufferConfigInternal<?>) config;
    }

    private static BufferConfigInternal<?> timeLimitBufferConfig(Long maxBytes, Long maxRecords, String bufferFullStrategy) {
        return ((SuppressedInternal<Object>) untilTimeLimit(DURATION, maxBytes, maxRecords, bufferFullStrategy)).bufferConfig();
    }

    @Test
    @DisplayName("timeLimit with maxRecords and shutdownWhenFull gives a buffer that shuts down when full (F10)")
    void timeLimitShutdownWhenFull() {
        final var config = timeLimitBufferConfig(null, 1L, SHUTDOWN);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(1L);
        assertThat(config.maxBytes()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    @DisplayName("timeLimit with maxBytes, maxRecords and emitEarlyWhenFull gives a buffer that emits early")
    void timeLimitEmitEarlyWhenFull() {
        final var config = timeLimitBufferConfig(1000L, 10L, EMIT);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.EMIT);
        assertThat(config.maxRecords()).isEqualTo(10L);
        assertThat(config.maxBytes()).isEqualTo(1000L);
    }

    @Test
    @DisplayName("timeLimit with a limit and no strategy keeps the Kafka Streams default of emitting early")
    void timeLimitDefaultStrategy() {
        final var config = timeLimitBufferConfig(null, 5L, null);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.EMIT);
        assertThat(config.maxRecords()).isEqualTo(5L);
    }

    @Test
    @DisplayName("timeLimit with shutdownWhenFull and no limits gives an unbounded buffer")
    void timeLimitShutdownWithoutLimits() {
        final var config = timeLimitBufferConfig(null, null, SHUTDOWN);
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(Long.MAX_VALUE);
        assertThat(config.maxBytes()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    @DisplayName("timeLimit with emitEarlyWhenFull and no limits is rejected")
    void timeLimitEmitWithoutLimits() {
        assertThatThrownBy(() -> timeLimitBufferConfig(null, null, EMIT))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("maxBytes");
    }

    @Test
    @DisplayName("windowCloses with maxRecords gives a buffer that shuts down when full")
    void windowClosesWithLimit() {
        final var config = internal(shutDownWhenFullBufferConfig(null, 3L));
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(3L);
    }

    @Test
    @DisplayName("windowCloses without limits gives an unbounded buffer")
    void windowClosesWithoutLimits() {
        final var config = internal(shutDownWhenFullBufferConfig(null, null));
        assertThat(config.bufferFullStrategy()).isEqualTo(BufferFullStrategy.SHUT_DOWN);
        assertThat(config.maxRecords()).isEqualTo(Long.MAX_VALUE);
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

    @Test
    @DisplayName("a negative limit is rejected")
    void negativeLimitRejected() {
        assertThatThrownBy(() -> timeLimitBufferConfig(null, -1L, SHUTDOWN))
                .isInstanceOf(TopologyException.class)
                .hasMessageContaining("maxRecords");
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
}
