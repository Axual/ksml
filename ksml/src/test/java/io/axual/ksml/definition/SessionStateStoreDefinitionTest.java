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

class SessionStateStoreDefinitionTest {
    private static final Duration RETENTION = Duration.ofSeconds(70);

    private static SessionStateStoreDefinition store(Duration retention) {
        return new SessionStateStoreDefinition("store", null, null, retention, UserType.UNKNOWN, UserType.UNKNOWN, true, null, true, "step2");
    }

    @Test
    @DisplayName("withDefaults gives a store without retention that of its sessions (AXPD-12452)")
    void withDefaultsFillsRetention() {
        assertThat(store(null).withDefaults(RETENTION).retention()).isEqualTo(RETENTION);
    }

    @Test
    @DisplayName("withDefaults keeps a declared retention (AXPD-12452)")
    void withDefaultsKeepsDeclaredRetention() {
        assertThat(store(Duration.ofHours(1)).withDefaults(RETENTION).retention()).isEqualTo(Duration.ofHours(1));
    }

    @Test
    @DisplayName("withDefaults keeps the other options, also as declared for the KSML 1.x upgrade check (AXPD-12452)")
    void withDefaultsKeepsOtherOptions() {
        final var result = store(null).withDefaults(RETENTION);

        assertThat(result.name()).isEqualTo("store");
        assertThat(result.persistent()).isTrue();
        assertThat(result.declaredTimestamped()).isNull();
        assertThat(result.declaredLogging()).isNull();
        assertThat(result.caching()).isTrue();
        assertThat(result.generatedName()).isTrue();
        assertThat(result.ksml1Name()).isEqualTo("step2");
    }
}
