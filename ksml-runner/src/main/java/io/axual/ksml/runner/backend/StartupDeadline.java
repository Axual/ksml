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

import java.lang.management.ManagementFactory;
import java.time.Duration;

/**
 * The deadline that all startup checks share. It ends {@link #LIMIT} after the JVM started, not after the checks
 * started: the startup probe of the Helm chart counts from the start of the container, and the JVM, the Python context
 * and the topology build come before the checks. So the time before the checks counts, and the rest of the probe is
 * left for the start of Kafka Streams. Each check takes the time that is left.
 */
final class StartupDeadline {
    /** The time from the start of the JVM to the end of the startup checks. */
    static final Duration LIMIT = Duration.ofSeconds(90);

    private final long endNanos;
    private final Duration limit;

    private StartupDeadline(long endNanos, Duration limit) {
        this.endNanos = endNanos;
        this.limit = limit;
    }

    /** The deadline {@link #LIMIT} after the start of the JVM. */
    static StartupDeadline fromJvmStart() {
        final var elapsed = Math.max(0, System.currentTimeMillis() - ManagementFactory.getRuntimeMXBean().getStartTime());
        return new StartupDeadline(System.nanoTime() + LIMIT.minusMillis(elapsed).toNanos(), LIMIT);
    }

    /** A deadline the given time from now, for tests. */
    static StartupDeadline in(Duration time) {
        return new StartupDeadline(System.nanoTime() + time.toNanos(), time);
    }

    /** The time that is left, zero when the deadline has passed. */
    Duration remaining() {
        return Duration.ofNanos(Math.max(0, endNanos - System.nanoTime()));
    }

    /** The time that is left, but at most {@code cap}. */
    Duration remaining(Duration cap) {
        final var left = remaining();
        return left.compareTo(cap) < 0 ? left : cap;
    }

    /** Whether the deadline has passed. */
    boolean passed() {
        return remaining().isZero();
    }

    /** The end of the deadline, on the scale of {@link System#nanoTime()}. */
    long endNanos() {
        return endNanos;
    }

    /** For messages: how the deadline is counted. */
    String describe() {
        return limit.equals(LIMIT)
                ? "the " + LIMIT.toSeconds() + " seconds after the start of KSML that all startup checks share"
                : "the " + limit.toMillis() + " ms that all startup checks share";
    }
}
