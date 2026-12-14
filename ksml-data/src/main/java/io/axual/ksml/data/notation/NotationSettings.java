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

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * The names of the notation settings in the runner config. A notation gets them in
 * {@link NotationContext#settings()}, apart from the serde configs.
 */
public final class NotationSettings {
    public static final String WIRE_FORMAT = "wireFormat";
    private static final String CONFLUENT_PROTOBUF = "confluent_protobuf";
    public static final String EXTRA_FIELDS = "extraFields";
    public static final String WRITER_SCHEMA_CHECK = "writerSchemaCheck";

    private NotationSettings() {
    }

    /**
     * Refuses a notation entry that has a setting its type does not accept. The KSML runner and the test runner
     * both use this check, so they give the same message.
     *
     * @param notationName the name of the notation entry
     * @param notationType the type of the notation entry
     * @param settings     the settings of the notation entry
     * @param accepted     the settings that the type accepts
     * @throws DataException when a setting is not accepted
     */
    public static void checkAccepted(String notationName, String notationType, Map<String, String> settings, Set<String> accepted) {
        for (final var setting : settings.keySet()) {
            if (!accepted.contains(setting) && WIRE_FORMAT.equals(setting)) {
                throw new DataException("Notation '" + notationName + "' of type '" + notationType
                        + "' does not accept the setting '" + WIRE_FORMAT + "'. " + WIRE_FORMAT
                        + " is a setting of apicurio_protobuf only."
                        + (CONFLUENT_PROTOBUF.equals(notationType) ? " confluent_protobuf always uses the Confluent wire format." : "")
                        + " Remove " + WIRE_FORMAT + " from this notation");
            }
            if (!accepted.contains(setting)) {
                final var allowed = accepted.isEmpty() ? "none" : String.join(", ", new TreeSet<>(accepted));
                throw new DataException("Notation '" + notationName + "' of type '" + notationType
                        + "' does not accept the setting '" + setting + "'. Settings this type accepts: " + allowed);
            }
        }
    }
}
