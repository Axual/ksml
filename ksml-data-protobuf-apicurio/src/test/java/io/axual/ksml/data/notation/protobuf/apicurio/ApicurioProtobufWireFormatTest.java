package io.axual.ksml.data.notation.protobuf.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Apicurio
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

import io.apicurio.registry.serde.config.SerdeConfig;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.NotationSettings;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApicurioProtobufWireFormatTest {
    @Test
    void readsTheWireFormatSetting() {
        assertThat(ApicurioProtobufWireFormat.isConfluent(Map.of(NotationSettings.WIRE_FORMAT, "confluent"))).isTrue();
        assertThat(ApicurioProtobufWireFormat.isConfluent(Map.of(NotationSettings.WIRE_FORMAT, "apicurio"))).isFalse();
        assertThat(ApicurioProtobufWireFormat.isConfluent(Map.of())).isFalse();
        assertThat(ApicurioProtobufWireFormat.isConfluent(null)).isFalse();
    }

    @Test
    void setsTheFourSettingsAndKeepsWhatTheConfigSets() {
        final var apicurio = ApicurioProtobufWireFormat.withSettings(new HashMap<>(), false);
        assertThat(apicurio).containsEntry(SerdeConfig.SEND_TYPE_REF, true).containsEntry(SerdeConfig.READ_TYPE_REF, true)
                .containsEntry(SerdeConfig.SEND_INDEXES, false).containsEntry(SerdeConfig.READ_INDEXES, false)
                .doesNotContainKey(SerdeConfig.VALIDATION_ENABLED);

        final var configs = new HashMap<String, Object>();
        configs.put(SerdeConfig.SEND_INDEXES, "true");
        final var confluent = ApicurioProtobufWireFormat.withSettings(configs, true);
        assertThat(confluent).containsEntry(SerdeConfig.SEND_TYPE_REF, false).containsEntry(SerdeConfig.READ_TYPE_REF, false)
                .containsEntry(SerdeConfig.SEND_INDEXES, "true").containsEntry(SerdeConfig.READ_INDEXES, true)
                .containsEntry(SerdeConfig.VALIDATION_ENABLED, false);
    }

    @Test
    void stopsAtASettingThatDoesNotFitTheWireFormat() {
        ApicurioProtobufWireFormat.check("pb", null, true);
        ApicurioProtobufWireFormat.check("pb", Map.of(SerdeConfig.READ_INDEXES, " TRUE "), true);
        final Map<String, Object> configs = Map.of(SerdeConfig.SEND_TYPE_REF, false);
        assertThatThrownBy(() -> ApicurioProtobufWireFormat.check("pb", configs, false))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("Notation 'pb' has wireFormat apicurio, but its config sets " + SerdeConfig.SEND_TYPE_REF + " to false."
                        + " Remove this setting: KSML sets it to true for wireFormat apicurio. To use the other wire format, set wireFormat to confluent");
    }

    @Test
    void writesTheFirstIndexAsOneByte() {
        assertThat(ApicurioProtobufWireFormat.shortFirstIndex(new byte[]{0, 0, 0, 0, 9, 2, 0, 0x0a, 1, 0x41}))
                .containsExactly(0, 0, 0, 0, 9, 0, 0x0a, 1, 0x41);
        assertThat(ApicurioProtobufWireFormat.shortFirstIndex(new byte[]{0, 0, 0, 0, 9, 2, 0})).containsExactly(0, 0, 0, 0, 9, 0);
        // Other indexes, a short array and null stay as they are
        final var nested = new byte[]{0, 0, 0, 0, 9, 4, 2, 0};
        assertThat(ApicurioProtobufWireFormat.shortFirstIndex(nested)).isSameAs(nested);
        final var second = new byte[]{0, 0, 0, 0, 9, 2, 2};
        assertThat(ApicurioProtobufWireFormat.shortFirstIndex(second)).isSameAs(second);
        final var shortData = new byte[]{0, 0, 0, 0, 9, 2};
        assertThat(ApicurioProtobufWireFormat.shortFirstIndex(shortData)).isSameAs(shortData);
        assertThat(ApicurioProtobufWireFormat.shortFirstIndex((byte[]) null)).isNull();
    }

    @Test
    void wrapsASerializer() {
        final var calls = new HashMap<String, Object>();
        final Serializer<Object> delegate = new Serializer<>() {
            @Override
            public void configure(Map<String, ?> configs, boolean isKey) {
                calls.put("configure", isKey);
            }

            @Override
            public byte[] serialize(String topic, Object data) {
                return new byte[]{0, 0, 0, 0, 1, 2, 0, 7};
            }

            @Override
            public void close() {
                calls.put("close", true);
            }
        };
        try (final var serializer = ApicurioProtobufWireFormat.shortFirstIndex(delegate)) {
            serializer.configure(Map.of(), true);
            assertThat(serializer.serialize("t", "x")).containsExactly(0, 0, 0, 0, 1, 0, 7);
            assertThat(serializer.serialize("t", null, "x")).containsExactly(0, 0, 0, 0, 1, 0, 7);
        }
        assertThat(calls).containsEntry("configure", true).containsEntry("close", true);
    }
}
