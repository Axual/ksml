package io.axual.ksml.data.notation.apicurio;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Apicurio common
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

import io.apicurio.registry.serde.Default4ByteIdHandler;
import io.apicurio.registry.serde.config.SerdeConfig;
import io.axual.ksml.data.exception.DataException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;

/**
 * Stops a record that does not start with the magic byte before the Apicurio deserializer reads it. Without headers
 * on, Apicurio would try to read such a record without a schema id and fail with an error that does not say why.
 */
public class MagicByteCheckingDeserializer implements Deserializer<Object> {
    static final String PRODUCER_SETTINGS = ApicurioConfigChecks.HEADERS_ENABLED + "=false, " + SerdeConfig.USE_ID + "="
            + ApicurioConfigChecks.CONTENT_ID + " and " + SerdeConfig.ID_HANDLER + "=" + Default4ByteIdHandler.class.getName();

    private final String format;
    private final Deserializer<Object> delegate;
    private String where = "record value";

    /**
     * @param format   the data format, for the error, such as "Avro"
     * @param delegate the Apicurio deserializer
     */
    public MagicByteCheckingDeserializer(String format, Deserializer<Object> delegate) {
        this.format = format;
        this.delegate = delegate;
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        where = isKey ? "record key" : "record value";
        delegate.configure(configs, isKey);
    }

    @Override
    public Object deserialize(String topic, byte[] data) {
        return deserialize(topic, null, data);
    }

    @Override
    public Object deserialize(String topic, Headers headers, byte[] data) {
        if (data == null) return delegate.deserialize(topic, headers, data);
        // A value can start with 0x00 by chance, so a record with the id in a header is refused first
        final var idHeader = idHeader(headers);
        if (idHeader != null) {
            throw new DataException("Apicurio " + format + " " + where + " (" + data.length + " bytes) has the Kafka header " + idHeader
                    + ": the producer wrote the schema id in a header, which KSML does not read. The producer must use "
                    + PRODUCER_SETTINGS + ".");
        }
        if (data.length == 0 || data[0] != 0) {
            final var first = data.length == 0 ? "the " + where + " is empty" : String.format("the first byte is 0x%02x", data[0]);
            throw new DataException("Apicurio " + format + " " + where + " (" + data.length + " bytes): " + first
                    + ", not the magic byte 0x00. " + hint(headers));
        }
        return delegate.deserialize(topic, headers, data);
    }

    @Override
    public void close() {
        delegate.close();
    }

    // The header of the side that is read, such as apicurio.value.contentId or apicurio.value.globalId
    private String idHeader(Headers headers) {
        if (headers == null) return null;
        final var prefix = "record key".equals(where) ? "apicurio.key." : "apicurio.value.";
        for (final Header header : headers) {
            if (header.key().startsWith(prefix) && header.key().endsWith("Id")) return header.key();
        }
        return null;
    }

    private static String hint(Headers headers) {
        if (headers != null) {
            for (final Header header : headers) {
                if (header.key().startsWith("apicurio.")) {
                    return "The record has the Kafka header " + header.key() + ": the producer wrote the schema id in a header, "
                            + "which KSML does not read. The producer must use " + PRODUCER_SETTINGS + ".";
                }
            }
        }
        return "The record was not written by an Apicurio serializer with " + PRODUCER_SETTINGS + ".";
    }
}
