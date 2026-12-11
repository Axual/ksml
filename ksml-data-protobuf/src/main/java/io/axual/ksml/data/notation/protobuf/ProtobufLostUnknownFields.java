package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;
import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataMap;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.data.util.HiddenKeys;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Logs and counts the unknown fields that a user function loses: it got a Protobuf message with unknown fields and
 * returned a value of the same message type without them, for example a new dict. Each pattern (function, message and
 * field numbers) is logged once, then at most once a minute with the number of records since the last line.
 */
@Slf4j
final class ProtobufLostUnknownFields {
    static final String METRIC = "protobuf_dropped_fields";
    static final String REASON = "unknown-fields";
    static final long LOG_INTERVAL = Duration.ofMinutes(1).toNanos();
    static final int MAX_PATTERNS = 10_000;
    private final String entryName;
    private final NotationMetrics metrics;
    private final LongSupplier clock;
    private final Consumer<String> warnings;
    private final Map<String, Pattern> patterns = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Pattern> eldest) {
            return size() > MAX_PATTERNS;
        }
    };

    private static final class Pattern {
        private long lastLog;
        private long count;
    }

    ProtobufLostUnknownFields(String entryName, NotationMetrics metrics) {
        this(entryName, metrics, System::nanoTime, log::warn);
    }

    ProtobufLostUnknownFields(String entryName, NotationMetrics metrics, LongSupplier clock, Consumer<String> warnings) {
        this.entryName = entryName;
        this.metrics = metrics != null ? metrics : NotationMetrics.NONE;
        this.clock = clock;
        this.warnings = warnings;
    }

    /**
     * Checks the result of a user function against the values it got.
     *
     * @param function the name of the function
     * @param type     the type of the result
     * @param result   the result
     * @param inputs   the values the function got
     */
    void check(String function, DataType type, DataObject result, DataObject... inputs) {
        final var read = unknownFieldNumbers(inputs);
        if (read.isEmpty()) return;

        final var targets = new HashSet<String>();
        if (type instanceof StructType structType && structType.schema() instanceof ProtobufStructSchema schema && schema.descriptor() != null)
            targets.add(schema.descriptor().getFullName());
        walk(result, struct -> {
            final var name = HiddenKeys.messageName(struct);
            if (name != null) targets.add(name);
        });
        final var written = unknownFieldNumbers(result);

        // By field number, so a reducer or merger that returns one of its inputs loses nothing
        for (final var entry : read.entrySet()) {
            if (!targets.contains(entry.getKey())) continue;
            final var lost = new TreeSet<>(entry.getValue());
            lost.removeAll(written.getOrDefault(entry.getKey(), Set.of()));
            if (!lost.isEmpty()) report(function, entry.getKey(), lost);
        }
    }

    // The unknown field numbers per message name
    private static Map<String, Set<Integer>> unknownFieldNumbers(DataObject... values) {
        final var result = new HashMap<String, Set<Integer>>();
        for (final var value : values) {
            walk(value, struct -> {
                final var name = HiddenKeys.messageName(struct);
                if (name != null && struct.get(HiddenKeys.UNKNOWN) instanceof DataBytes bytes && bytes.value() != null && bytes.value().length > 0)
                    result.computeIfAbsent(name, k -> new HashSet<>()).addAll(fieldNumbers(bytes.value()));
            });
        }
        return result;
    }

    private static Set<Integer> fieldNumbers(byte[] bytes) {
        try {
            return UnknownFieldSet.parseFrom(bytes).asMap().keySet();
        } catch (InvalidProtocolBufferException _) {
            // Python changed the bytes; they are lost all the same
            return Set.of(0);
        }
    }

    private void report(String function, String message, Set<Integer> numbers) {
        metrics.increment(METRIC, Map.of("target", message, "notation", entryName, "reason", REASON));
        final var key = function + "\n" + message + "\n" + numbers;
        final long now = clock.getAsLong();
        final long since;
        synchronized (patterns) {
            final var pattern = patterns.get(key);
            if (pattern == null) {
                final var created = new Pattern();
                created.lastLog = now;
                patterns.put(key, created);
                since = 0;
            } else {
                pattern.count++;
                if (now - pattern.lastLog < LOG_INTERVAL) return;
                since = pattern.count;
                pattern.count = 0;
                pattern.lastLog = now;
            }
        }
        warnings.accept(since == 0
                ? "Python function %s returned %s without the unknown fields %s of its input; they are not written. Change the dict that the function got to keep them"
                .formatted(function, message, numbers)
                : "Python function %s returned %s without the unknown fields %s of its input, %d times since the last line; they are not written"
                .formatted(function, message, numbers, since));
    }

    private static void walk(DataObject value, Consumer<DataStruct> action) {
        switch (value) {
            case DataStruct struct when !struct.isNull() -> {
                action.accept(struct);
                struct.entrySet().forEach(e -> walk(e.getValue(), action));
            }
            case DataList list when !list.isNull() -> list.forEach(v -> walk(v, action));
            case DataMap map when !map.isNull() -> map.entrySet().forEach(e -> walk(e.getValue(), action));
            case DataTuple tuple -> tuple.elements().forEach(v -> walk(v, action));
            case null, default -> {
                // No struct in it
            }
        }
    }
}
