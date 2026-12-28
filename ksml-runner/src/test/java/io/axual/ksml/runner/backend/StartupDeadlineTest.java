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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class StartupDeadlineTest {
    private static final Duration LIMIT = Duration.ofSeconds(90);

    @Test
    @DisplayName("ends the limit after the start when the start was quick")
    void endsTheLimitAfterTheStart() {
        final var deadline = StartupDeadline.afterStart(LIMIT, Duration.ofSeconds(10));

        assertThat(deadline.remaining()).isBetween(Duration.ofSeconds(79), Duration.ofSeconds(80));
    }

    @Test
    @DisplayName("gives the checks at least the minimum time when the start used up the limit")
    void givesTheChecksTheMinimumTimeAfterASlowStart() {
        final var deadline = StartupDeadline.afterStart(LIMIT, Duration.ofSeconds(95));

        assertThat(deadline.passed()).isFalse();
        assertThat(deadline.remaining()).isBetween(StartupDeadline.MIN_CHECK_TIME.minusSeconds(1), StartupDeadline.MIN_CHECK_TIME);
    }

    @Test
    @DisplayName("gives the checks the minimum time when less than that is left of the limit")
    void givesTheChecksTheMinimumTimeWhenLittleIsLeft() {
        final var deadline = StartupDeadline.afterStart(LIMIT, Duration.ofSeconds(80));

        assertThat(deadline.remaining()).isBetween(StartupDeadline.MIN_CHECK_TIME.minusSeconds(1), StartupDeadline.MIN_CHECK_TIME);
    }

    @Test
    @DisplayName("takes the limit of the setting")
    void takesTheLimitOfTheSetting() {
        final var deadline = StartupDeadline.afterStart(Duration.ofSeconds(200), Duration.ofSeconds(20));

        assertThat(deadline.remaining()).isBetween(Duration.ofSeconds(179), Duration.ofSeconds(180));
        assertThat(deadline.describe()).contains("200 seconds after the start of KSML", "ksml.startupChecksTimeoutSeconds");
    }

    @Test
    @DisplayName("has no minimum in tests")
    void hasNoMinimumInTests() {
        assertThat(StartupDeadline.in(Duration.ZERO).passed()).isTrue();
    }
}
