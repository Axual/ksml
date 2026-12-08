package io.axual.ksml.data.notation;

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

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * The Kafka headers in which Apicurio and Confluent serializers put the schema id of a record key or value. Kafka
 * Streams copies the headers of an input record to every record it writes, so these headers are stale when KSML
 * writes the record with its own schema id.
 */
public final class SchemaIdHeaders {
    public static final String CONFLUENT_KEY = "__key_schema_id";
    public static final String CONFLUENT_VALUE = "__value_schema_id";
    public static final String APICURIO_KEY_PREFIX = "apicurio.key.";
    public static final String APICURIO_VALUE_PREFIX = "apicurio.value.";
    public static final String APICURIO_PROTOBUF_TYPE = "apicurio.protobuf.type";
    public static final String APICURIO_PROTOBUF_TYPE_KEY = "apicurio.protobuf.type.key";
    // Apicurio settings that rename a header: apicurio.registry.headers.(key|value).(globalId|contentId|...).name
    private static final String APICURIO_RENAME_KEY_PREFIX = "apicurio.registry.headers.key.";
    private static final String APICURIO_RENAME_VALUE_PREFIX = "apicurio.registry.headers.value.";
    private static final String APICURIO_RENAME_SUFFIX = ".name";

    private final Set<String> renamedKeyNames;
    private final Set<String> renamedValueNames;

    /**
     * @param renamedKeyNames   header names that notation settings give to the schema id headers of keys
     * @param renamedValueNames header names that notation settings give to the schema id headers of values
     */
    public SchemaIdHeaders(Set<String> renamedKeyNames, Set<String> renamedValueNames) {
        this.renamedKeyNames = Set.copyOf(renamedKeyNames);
        this.renamedValueNames = Set.copyOf(renamedValueNames);
    }

    /**
     * @param name a Kafka header name
     * @return whether the header holds or describes the schema of a record key
     */
    public boolean isKeySchemaIdHeader(String name) {
        if (name == null) return false;
        return name.equals(CONFLUENT_KEY)
                || name.startsWith(APICURIO_KEY_PREFIX)
                || name.equals(APICURIO_PROTOBUF_TYPE_KEY)
                || renamedKeyNames.contains(name);
    }

    /**
     * @param name a Kafka header name
     * @return whether the header holds or describes the schema of a record value
     */
    public boolean isValueSchemaIdHeader(String name) {
        if (name == null) return false;
        return name.equals(CONFLUENT_VALUE)
                || name.startsWith(APICURIO_VALUE_PREFIX)
                || name.equals(APICURIO_PROTOBUF_TYPE)
                || renamedValueNames.contains(name);
    }

    /**
     * Returns new headers without the schema id headers of the key, the value or both. The given headers are not
     * changed, because Kafka Streams shares them between all branches of a stream.
     *
     * @param headers     the headers of a record, may be null
     * @param removeKey   whether to remove the schema id headers of the key
     * @param removeValue whether to remove the schema id headers of the value
     * @return a new headers object with all other headers, in the same order
     */
    public Headers without(Headers headers, boolean removeKey, boolean removeValue) {
        final var result = new RecordHeaders();
        if (headers == null) return result;
        for (Header header : headers) {
            final var remove = (removeKey && isKeySchemaIdHeader(header.key()))
                    || (removeValue && isValueSchemaIdHeader(header.key()));
            if (!remove) result.add(header);
        }
        return result;
    }

    /**
     * Returns the header names that the settings of a notation give to the schema id headers of keys or values.
     *
     * @param serdeConfigs the serde settings of a notation, may be null
     * @param isKey        true for the names of key headers, false for the names of value headers
     * @return the renamed header names, may be empty
     */
    public static Set<String> renamedNames(Map<String, ?> serdeConfigs, boolean isKey) {
        final var result = new TreeSet<String>();
        if (serdeConfigs == null) return result;
        final var prefix = isKey ? APICURIO_RENAME_KEY_PREFIX : APICURIO_RENAME_VALUE_PREFIX;
        for (final var entry : serdeConfigs.entrySet()) {
            final var key = entry.getKey();
            if (key != null && key.startsWith(prefix) && key.endsWith(APICURIO_RENAME_SUFFIX)
                    && entry.getValue() != null && !entry.getValue().toString().isBlank()) {
                result.add(entry.getValue().toString().trim());
            }
        }
        return result;
    }
}
