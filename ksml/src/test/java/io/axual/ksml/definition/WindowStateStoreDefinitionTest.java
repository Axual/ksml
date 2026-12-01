package io.axual.ksml.definition;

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

import io.axual.ksml.type.UserType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class WindowStateStoreDefinitionTest {
    private static final Duration RETENTION = Duration.ofSeconds(70);
    private static final Duration WINDOW_SIZE = Duration.ofMinutes(1);

    private static WindowStateStoreDefinition store(Duration retention, Duration windowSize) {
        return new WindowStateStoreDefinition("store", null, null, retention, windowSize, true, UserType.UNKNOWN, UserType.UNKNOWN, true, null, true, "step2");
    }

    @Test
    @DisplayName("withDefaults gives a store without retention and window size those of its windows (AXPD-12452)")
    void withDefaultsFillsRetentionAndWindowSize() {
        final var result = store(null, null).withDefaults(RETENTION, WINDOW_SIZE);

        assertThat(result.retention()).isEqualTo(RETENTION);
        assertThat(result.windowSize()).isEqualTo(WINDOW_SIZE);
    }

    @Test
    @DisplayName("withDefaults keeps a declared retention and window size (AXPD-12452)")
    void withDefaultsKeepsDeclaredValues() {
        final var result = store(Duration.ofHours(1), Duration.ofMinutes(5)).withDefaults(RETENTION, WINDOW_SIZE);

        assertThat(result.retention()).isEqualTo(Duration.ofHours(1));
        assertThat(result.windowSize()).isEqualTo(Duration.ofMinutes(5));
    }

    @Test
    @DisplayName("withDefaults fills only the value that the store leaves out (AXPD-12452)")
    void withDefaultsFillsEachValueOnItsOwn() {
        assertThat(store(Duration.ofHours(1), null).withDefaults(RETENTION, WINDOW_SIZE))
                .returns(Duration.ofHours(1), WindowStateStoreDefinition::retention)
                .returns(WINDOW_SIZE, WindowStateStoreDefinition::windowSize);
        assertThat(store(null, Duration.ofMinutes(5)).withDefaults(RETENTION, WINDOW_SIZE))
                .returns(RETENTION, WindowStateStoreDefinition::retention)
                .returns(Duration.ofMinutes(5), WindowStateStoreDefinition::windowSize);
    }

    @Test
    @DisplayName("withDefaults keeps the other options, also as declared for the KSML 1.x upgrade check (AXPD-12452)")
    void withDefaultsKeepsOtherOptions() {
        final var result = store(null, null).withDefaults(RETENTION, WINDOW_SIZE);

        assertThat(result.name()).isEqualTo("store");
        assertThat(result.persistent()).isTrue();
        assertThat(result.declaredTimestamped()).isNull();
        assertThat(result.declaredLogging()).isNull();
        assertThat(result.retainDuplicates()).isTrue();
        assertThat(result.caching()).isTrue();
        assertThat(result.generatedName()).isTrue();
        assertThat(result.ksml1Name()).isEqualTo("step2");
    }
}
