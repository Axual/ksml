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

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;

/**
 * A warning log that logs each pattern once, then at most once a minute with the number of times it happened since
 * the last line. It keeps at most {@link #MAX_PATTERNS} patterns, so data with many patterns can not fill the memory.
 */
final class ProtobufPatternLog {
    static final long LOG_INTERVAL = Duration.ofMinutes(1).toNanos();
    static final int MAX_PATTERNS = 10_000;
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

    ProtobufPatternLog(LongSupplier clock, Consumer<String> warnings) {
        this.clock = clock;
        this.warnings = warnings;
    }

    /**
     * Logs a pattern, when it is new or its last line is a minute old.
     *
     * @param key     the pattern
     * @param message makes the line from the number of times since the last line, which is 0 for a new pattern
     */
    void log(String key, LongFunction<String> message) {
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
        warnings.accept(message.apply(since));
    }
}
