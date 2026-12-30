package io.axual.ksml.operation.parser;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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


import io.axual.ksml.parser.FieldParsers;
import io.axual.ksml.data.schema.EnumSchema;
import io.axual.ksml.dsl.KSMLDSL;
import io.axual.ksml.exception.TopologyException;
import io.axual.ksml.generator.TopologyResources;
import io.axual.ksml.operation.SuppressOperation;
import io.axual.ksml.parser.ChoiceParser;
import io.axual.ksml.parser.StructsParser;
import org.apache.kafka.streams.kstream.Suppressed;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static io.axual.ksml.dsl.KSMLDSL.Operations;

public class SuppressOperationParser extends OperationParser<SuppressOperation> {
    private final StructsParser<SuppressOperation> untilTimeLimitParser;
    private final StructsParser<SuppressOperation> untilWindowClosesParser;

    public SuppressOperationParser(TopologyResources resources) {
        super(KSMLDSL.Operations.SUPPRESS, resources);
        final var bufferFullSchema = new EnumSchema(
                FieldParsers.SCHEMA_NAMESPACE,
                "BufferFullStrategy",
                "What to do when the buffer is full",
                List.of(new EnumSchema.Symbol(Operations.Suppress.BUFFER_FULL_STRATEGY_EMIT), new EnumSchema.Symbol(Operations.Suppress.BUFFER_FULL_STRATEGY_SHUTDOWN)));
        // Kafka Streams allows only shutdownWhenFull with windowCloses
        final var windowClosesBufferFullSchema = new EnumSchema(
                FieldParsers.SCHEMA_NAMESPACE,
                "WindowClosesBufferFullStrategy",
                "What to do when the buffer is full. Only " + Operations.Suppress.BUFFER_FULL_STRATEGY_SHUTDOWN + " is allowed",
                List.of(new EnumSchema.Symbol(Operations.Suppress.BUFFER_FULL_STRATEGY_SHUTDOWN)));

        untilTimeLimitParser = FieldParsers.structsParser(
                SuppressOperation.class,
                "UntilTimeLimit",
                "Operation to suppress messages in the source stream until a time limit is reached",
                operationNameField(),
                FieldParsers.durationField(Operations.Suppress.DURATION, "The duration for which messages are suppressed"),
                FieldParsers.optional(FieldParsers.longOrStringField(Operations.Suppress.BUFFER_MAXBYTES, "The maximum number of bytes in the buffer")),
                FieldParsers.optional(FieldParsers.longOrStringField(Operations.Suppress.BUFFER_MAXRECORDS, "The maximum number of records in the buffer")),
                FieldParsers.optional(FieldParsers.enumField(Operations.Suppress.BUFFER_FULL_STRATEGY, bufferFullSchema)),
                (name, duration, maxBytes, maxRecords, strategy, tags) -> SuppressOperation.create(
                        statefulOperationConfig(name, tags),
                        untilTimeLimit(duration, maxBytes, maxRecords, strategy)));
        untilWindowClosesParser = FieldParsers.structsParser(
                SuppressOperation.class,
                "UntilWindowCloses",
                "Operation to suppress messages in the source stream until a window limit is reached",
                operationNameField(),
                FieldParsers.optional(FieldParsers.longOrStringField(Operations.Suppress.BUFFER_MAXBYTES, "The maximum number of bytes in the buffer")),
                FieldParsers.optional(FieldParsers.longOrStringField(Operations.Suppress.BUFFER_MAXRECORDS, "The maximum number of records in the buffer")),
                FieldParsers.optional(FieldParsers.enumField(Operations.Suppress.BUFFER_FULL_STRATEGY, windowClosesBufferFullSchema)),
                (name, maxBytes, maxRecords, _, tags) -> SuppressOperation.createWindowed(
                        statefulOperationConfig(name, tags),
                        Suppressed.untilWindowCloses(shutDownWhenFullBufferConfig(maxBytes, maxRecords))));
    }

    public StructsParser<SuppressOperation> parser() {
        return new ChoiceParser<>(
                Operations.Suppress.UNTIL,
                "SuppressType",
                "Operation to suppress messages in the source stream until a certain limit is reached",
                null,
                Map.of(Operations.Suppress.UNTIL_TIME_LIMIT, untilTimeLimitParser,
                        Operations.Suppress.UNTIL_WINDOW_CLOSES, untilWindowClosesParser));
    }

    // Without a strategy: emits early when limited, unbounded when not (Kafka Streams defaults)
    private static Suppressed<Object> untilTimeLimit(Duration duration, Long maxBytes, Long maxRecords, String bufferFullStrategy) {
        if (Operations.Suppress.BUFFER_FULL_STRATEGY_SHUTDOWN.equals(bufferFullStrategy)) {
            return Suppressed.untilTimeLimit(duration, shutDownWhenFullBufferConfig(maxBytes, maxRecords));
        }
        final var limited = limitedBufferConfig(maxBytes, maxRecords);
        if (Operations.Suppress.BUFFER_FULL_STRATEGY_EMIT.equals(bufferFullStrategy)) {
            if (limited == null) {
                throw new TopologyException("Suppress bufferFullStrategy " + Operations.Suppress.BUFFER_FULL_STRATEGY_EMIT
                        + " needs " + Operations.Suppress.BUFFER_MAXBYTES + " and/or " + Operations.Suppress.BUFFER_MAXRECORDS);
            }
            return Suppressed.untilTimeLimit(duration, limited.emitEarlyWhenFull());
        }
        return Suppressed.untilTimeLimit(duration, limited);
    }

    // Shuts down when full; unbounded when no limit is set
    private static Suppressed.StrictBufferConfig shutDownWhenFullBufferConfig(Long maxBytes, Long maxRecords) {
        final var limited = limitedBufferConfig(maxBytes, maxRecords);
        return limited != null ? limited.shutDownWhenFull() : Suppressed.BufferConfig.unbounded();
    }

    // Returns a buffer config with the given limits, or null when no limit is set
    private static Suppressed.EagerBufferConfig limitedBufferConfig(Long maxBytes, Long maxRecords) {
        Suppressed.EagerBufferConfig result = null;
        if (maxBytes != null) {
            result = Suppressed.BufferConfig.maxBytes(checkLimit(Operations.Suppress.BUFFER_MAXBYTES, maxBytes));
        }
        if (maxRecords != null) {
            final var records = checkLimit(Operations.Suppress.BUFFER_MAXRECORDS, maxRecords);
            result = result == null ? Suppressed.BufferConfig.maxRecords(records) : result.withMaxRecords(records);
        }
        return result;
    }

    private static long checkLimit(String field, long value) {
        if (value < 0) {
            throw new TopologyException("Suppress " + field + " must not be negative: " + value);
        }
        return value;
    }
}
