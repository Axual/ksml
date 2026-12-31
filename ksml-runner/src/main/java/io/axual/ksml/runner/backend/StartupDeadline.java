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
 * The deadline that all startup checks share. It ends the limit after the JVM started, not after the checks started:
 * the startup probe of the Helm chart counts from the start of the container, and the JVM, the Python context and the
 * topology build come before the checks. But the checks always get at least {@link #MIN_CHECK_TIME}, so a slow start
 * doesn't leave them no time on every start. Each check takes the time that is left.
 */
final class StartupDeadline {
    /** The default time from the start of the JVM to the end of the startup checks. */
    static final Duration LIMIT = Duration.ofSeconds(90);
    /** The time the checks always get, also when the start before them used up the limit. */
    static final Duration MIN_CHECK_TIME = Duration.ofSeconds(30);
    /** The runner setting that sets the limit, for messages. */
    static final String SETTING = "ksml.startupChecksTimeoutSeconds";
    /** The advice for a read that can't finish in time. */
    static final String RAISE_ADVICE = "raise " + SETTING + " and the startup probe with it (with the Helm chart: "
            + "ksmlRunnerConfig.startupChecksTimeoutSeconds and startupProbe.failureThreshold), and start again.";

    private final long endNanos;
    private final Duration totalTime;
    private final boolean fromJvmStart;

    private StartupDeadline(long endNanos, Duration limit, boolean fromJvmStart) {
        this.endNanos = endNanos;
        this.totalTime = limit;
        this.fromJvmStart = fromJvmStart;
    }

    /** The deadline the limit after the start of the JVM, but at least {@link #MIN_CHECK_TIME} from now. */
    static StartupDeadline fromJvmStart(Duration limit) {
        final var elapsed = Math.max(0, System.currentTimeMillis() - ManagementFactory.getRuntimeMXBean().getStartTime());
        return afterStart(limit, Duration.ofMillis(elapsed));
    }

    /** The deadline the limit after a start that was {@code elapsed} ago, but at least {@link #MIN_CHECK_TIME} from now. */
    static StartupDeadline afterStart(Duration limit, Duration elapsed) {
        final var left = limit.minus(elapsed);
        final var time = left.compareTo(MIN_CHECK_TIME) < 0 ? MIN_CHECK_TIME : left;
        return new StartupDeadline(System.nanoTime() + time.toNanos(), limit, true);
    }

    /** A deadline the given time from now, without a minimum, for tests. */
    static StartupDeadline in(Duration time) {
        return new StartupDeadline(System.nanoTime() + time.toNanos(), time, false);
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
        return fromJvmStart
                ? "the " + totalTime.toSeconds() + " seconds after the start of KSML that all startup checks share (" + SETTING + ")"
                : "the " + totalTime.toMillis() + " ms that all startup checks share";
    }
}
