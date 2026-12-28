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

import io.axual.ksml.exception.ExecutionException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StateRecordsTest {
    private static final String TOPIC = "acme-app-ksml-state";

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("an empty topic has no marker")
    void emptyTopicHasNoMarker() {
        assertThat(StateRecords.of(Map.of(), TOPIC).migrated()).isFalse();
    }

    @Test
    @DisplayName("reads the marker that this version writes, and the one of the guide")
    void readsMarker() {
        final var written = StateRecords.markerValue("2.0.0", Instant.parse("2026-12-18T10:00:00.123Z"));
        assertThat(new String(written, StandardCharsets.UTF_8)).isEqualTo("{\"version\":1,\"ksml\":\"2.0.0\",\"time\":\"2026-12-18T10:00:00Z\"}");

        assertThat(StateRecords.of(Map.of(StateRecords.MARKER_KEY, written), TOPIC).migrated()).isTrue();
        assertThat(StateRecords.of(Map.of(StateRecords.MARKER_KEY, bytes(StateRecords.markerExample())), TOPIC).migrated()).isTrue();
    }

    @Test
    @DisplayName("writes 'unknown' when the version of KSML is not known")
    void writesUnknownVersion() {
        assertThat(new String(StateRecords.markerValue("", Instant.EPOCH), StandardCharsets.UTF_8)).contains("\"ksml\":\"unknown\"");
    }

    @ParameterizedTest
    @ValueSource(strings = {"yes", "{\"version\": 1", "[1]", "{\"ksml\": \"2.0.0\"}", "{\"version\": \"one\"}"})
    @DisplayName("stops on a marker that it can't read, names the topic and the key, and gives a valid value")
    void stopsOnUnreadableMarker(String value) {
        final var records = Map.of(StateRecords.MARKER_KEY, bytes(value));

        assertThatThrownBy(() -> StateRecords.of(records, TOPIC))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("KSML can't read the record 'migration/2.0-repartition' in topic 'acme-app-ksml-state'")
                .hasMessageContaining("KSML doesn't overwrite the record")
                .hasMessageContaining(StateRecords.markerExample());
    }

    @Test
    @DisplayName("stops on a known key with a format version that it doesn't know")
    void stopsOnUnknownFormatVersion() {
        final var records = Map.of(StateRecords.MARKER_KEY, bytes("{\"version\": 2}"));

        assertThatThrownBy(() -> StateRecords.of(records, TOPIC))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("has format version 2, which this version of KSML can't read");
    }

    @Test
    @DisplayName("ignores the keys that it doesn't know, also with a value that it can't read")
    void ignoresUnknownKeys() {
        final var records = Map.of("migration/2.5-something", bytes("not json"), "ksml/other", bytes("{\"version\": 7}"));

        assertThat(StateRecords.of(records, TOPIC).migrated()).isFalse();
    }

    @Test
    @DisplayName("starts with the level that it supports, and stops on a higher level with the version that raised it")
    void checksMinLevel() {
        assertThat(StateRecords.of(Map.of(StateRecords.MIN_LEVEL_KEY, bytes("{\"version\": 1, \"level\": 1, \"ksml\": \"2.0.0\"}")), TOPIC).migrated()).isFalse();

        final var raised = Map.of(StateRecords.MIN_LEVEL_KEY, bytes("{\"version\": 1, \"level\": 2, \"ksml\": \"2.4.0\", \"time\": \"2027-01-01T00:00:00Z\"}"));
        assertThatThrownBy(() -> StateRecords.of(raised, TOPIC))
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("This application was changed by KSML 2.4.0 in a way that this version can't handle")
                .hasMessageContaining("Use KSML 2.4.0 or later.");

        final var withoutLevel = Map.of(StateRecords.MIN_LEVEL_KEY, bytes("{\"version\": 1}"));
        assertThatThrownBy(() -> StateRecords.of(withoutLevel, TOPIC)).hasMessageContaining("it has no integer 'level'");
    }
}
