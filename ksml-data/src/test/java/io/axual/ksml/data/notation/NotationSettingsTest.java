package io.axual.ksml.data.notation;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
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

import io.axual.ksml.data.exception.DataException;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NotationSettingsTest {
    private static final Map<String, String> SETTINGS = Map.of(NotationSettings.WIRE_FORMAT, "confluent");

    @Test
    void acceptedSettingPasses() {
        assertThatCode(() -> NotationSettings.checkAccepted("pb", "apicurio_protobuf", SETTINGS, Set.of(NotationSettings.WIRE_FORMAT)))
                .doesNotThrowAnyException();
    }

    @Test
    void refusedSettingNamesTheAcceptedSettingsInOrder() {
        final var accepted = Set.of(NotationSettings.WRITER_SCHEMA_CHECK, NotationSettings.WIRE_FORMAT);
        final var settings = Map.of(NotationSettings.EXTRA_FIELDS, "drop");
        assertThatThrownBy(() -> NotationSettings.checkAccepted("pb", "some_protobuf", settings, accepted))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("Notation 'pb' of type 'some_protobuf' does not accept the setting 'extraFields'."
                        + " Settings this type accepts: wireFormat, writerSchemaCheck");
    }

    @Test
    void refusedWireFormatSaysItIsForApicurioProtobufOnly() {
        final var accepted = Set.of(NotationSettings.WRITER_SCHEMA_CHECK, NotationSettings.EXTRA_FIELDS);
        assertThatThrownBy(() -> NotationSettings.checkAccepted("pb", "confluent_protobuf", SETTINGS, accepted))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("Notation 'pb' of type 'confluent_protobuf' does not accept the setting 'wireFormat'."
                        + " wireFormat is a setting of apicurio_protobuf only. confluent_protobuf always uses the Confluent"
                        + " wire format. Remove wireFormat from this notation");
    }

    @Test
    void refusedWireFormatOnOtherTypeSkipsTheConfluentNote() {
        final Set<String> accepted = Set.of();
        assertThatThrownBy(() -> NotationSettings.checkAccepted("n", "apicurio_avro", SETTINGS, accepted))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("Notation 'n' of type 'apicurio_avro' does not accept the setting 'wireFormat'."
                        + " wireFormat is a setting of apicurio_protobuf only. Remove wireFormat from this notation");
    }

    @Test
    void typeWithoutSettingsSaysNone() {
        final Map<String, String> settings = Map.of(NotationSettings.EXTRA_FIELDS, "drop");
        final Set<String> accepted = Set.of();
        assertThatThrownBy(() -> NotationSettings.checkAccepted("j", "json", settings, accepted))
                .isInstanceOf(DataException.class)
                .hasMessageEndingWith("Settings this type accepts: none");
    }
}
