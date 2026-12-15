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
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The {@code wireFormat} setting of an Apicurio Protobuf notation: {@code apicurio} (a type ref after the schema id)
 * or {@code confluent} (message indexes after the schema id, as the Confluent clients write them).
 */
final class ApicurioProtobufWireFormat {
    static final String APICURIO = "apicurio";
    static final String CONFLUENT = "confluent";

    private ApicurioProtobufWireFormat() {
    }

    /**
     * @param settings the notation settings
     * @return whether the notation uses the Confluent wire format
     */
    static boolean isConfluent(Map<String, String> settings) {
        return settings != null && CONFLUENT.equals(settings.get(NotationSettings.WIRE_FORMAT));
    }

    private static Map<String, Boolean> settings(boolean confluent) {
        final var result = new LinkedHashMap<String, Boolean>();
        result.put(SerdeConfig.SEND_TYPE_REF, !confluent);
        result.put(SerdeConfig.SEND_INDEXES, confluent);
        result.put(SerdeConfig.READ_TYPE_REF, !confluent);
        result.put(SerdeConfig.READ_INDEXES, confluent);
        return result;
    }

    /**
     * Stops when the serde configs set one of the wire format settings of the Apicurio serdes to another value than
     * the wire format needs.
     *
     * @param entryName the name of the notation entry
     * @param configs   the serde configs
     * @param confluent whether the notation uses the Confluent wire format
     * @throws DataException when a setting does not match
     */
    static void check(String entryName, Map<String, ?> configs, boolean confluent) {
        if (configs == null) return;
        final var wireFormat = confluent ? CONFLUENT : APICURIO;
        for (final var setting : settings(confluent).entrySet()) {
            final var value = configs.get(setting.getKey());
            if (value != null && Boolean.parseBoolean(value.toString().trim()) != setting.getValue()) {
                throw new DataException("Notation '" + entryName + "' has wireFormat " + wireFormat + ", but its config sets "
                        + setting.getKey() + " to " + value + ". Remove this setting: KSML sets it to " + setting.getValue()
                        + " for wireFormat " + wireFormat + ". To use the other wire format, set wireFormat to "
                        + (confluent ? APICURIO : CONFLUENT));
            }
        }
    }

    /**
     * Adds the wire format settings to serde configs. With the Confluent wire format the serializer does not check
     * the message name in the schema, because that check finds only top-level messages.
     *
     * @param configs   the serde configs, changed in place
     * @param confluent whether the notation uses the Confluent wire format
     * @return the configs
     */
    static Map<String, Object> withSettings(Map<String, Object> configs, boolean confluent) {
        settings(confluent).forEach(configs::putIfAbsent);
        if (confluent) configs.putIfAbsent(SerdeConfig.VALIDATION_ENABLED, false);
        return configs;
    }

    /**
     * Writes the message indexes [0] as the single byte {@code 00}, as the Confluent clients do. The Apicurio
     * serializer writes them as {@code 02 00}; a count of 1 is always followed by one index, so the change is safe.
     *
     * @param data the bytes of the Apicurio serializer
     * @return the bytes with the short form of the indexes [0]
     */
    static byte[] shortFirstIndex(byte[] data) {
        if (data == null || data.length < 7 || data[0] != 0 || data[5] != 2 || data[6] != 0) return data;
        final var result = new byte[data.length - 1];
        System.arraycopy(data, 0, result, 0, 5);
        System.arraycopy(data, 6, result, 5, data.length - 6);
        return result;
    }

    /**
     * Wraps a serializer so that it writes the indexes [0] as {@code 00}.
     *
     * @param serializer the Apicurio serializer
     * @return the wrapped serializer
     */
    static Serializer<Object> shortFirstIndex(Serializer<Object> serializer) {
        return new ShortFirstIndexSerializer(serializer);
    }

    private record ShortFirstIndexSerializer(Serializer<Object> delegate) implements Serializer<Object> {
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            delegate.configure(configs, isKey);
        }

        @Override
        public byte[] serialize(String topic, Object data) {
            return shortFirstIndex(delegate.serialize(topic, data));
        }

        @Override
        public byte[] serialize(String topic, Headers headers, Object data) {
            return shortFirstIndex(delegate.serialize(topic, headers, data));
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
