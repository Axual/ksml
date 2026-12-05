package io.axual.ksml.data.notation.protobuf.confluent;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Confluent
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

import io.axual.ksml.data.notation.protobuf.ProtobufHeaderCursor;
import io.axual.ksml.data.notation.protobuf.ProtobufHeaderReader;
import io.axual.ksml.data.notation.protobuf.ProtobufRecordHeader;
import io.confluent.kafka.serializers.schema.id.SchemaId;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.util.UUID;

/**
 * Reads the header that the Confluent Protobuf serializer writes, in the two places that Confluent 8.x uses.
 *
 * <p>Id in the value (the default): the magic byte {@code 00}, a 4-byte schema id, the message indexes, then the
 * message. Id in a record header: the Kafka header {@code __value_schema_id} (or {@code __key_schema_id}) holds the
 * magic byte {@code 01}, a 16-byte schema GUID and the message indexes, and the record is only the message. The header
 * is used only when the record does not start with the magic byte {@code 00}, because Kafka Streams copies the headers
 * of the input record to the records it writes.</p>
 */
public final class ConfluentProtobufHeaderReader implements ProtobufHeaderReader {
    private static final String FORMAT = "Confluent";
    private final String headerName;
    private final String where;

    /**
     * @param isKey whether the reader is for record keys
     */
    public ConfluentProtobufHeaderReader(boolean isKey) {
        this.headerName = isKey ? SchemaId.KEY_SCHEMA_ID_HEADER : SchemaId.VALUE_SCHEMA_ID_HEADER;
        this.where = isKey ? "record key" : "record value";
    }

    @Override
    public ProtobufRecordHeader read(byte[] data, Headers headers) {
        // A Protobuf message never starts with 0x00, because field number 0 is not allowed
        final boolean idInData = data.length > 0 && data[0] == SchemaId.MAGIC_BYTE_V0;
        final Header header = !idInData && headers != null ? headers.lastHeader(headerName) : null;
        if (header != null && header.value() != null) {
            final var cursor = new ProtobufHeaderCursor(FORMAT, "record header " + headerName, header.value());
            final var result = readIdAndIndexes(cursor, headers);
            if (cursor.remaining() != 0) {
                throw cursor.error(cursor.remaining() + " bytes are left after the message indexes");
            }
            return new ProtobufRecordHeader(result.schemaId(), result.schemaGuid(), null, result.messageIndexes(), 0, data.length);
        }
        final var cursor = new ProtobufHeaderCursor(FORMAT, where, data);
        return readIdAndIndexes(cursor, headers);
    }

    private static ProtobufRecordHeader readIdAndIndexes(ProtobufHeaderCursor cursor, Headers headers) {
        final int magic = cursor.readUnsignedByte("the magic byte");
        Long id = null;
        UUID guid = null;
        if (magic == SchemaId.MAGIC_BYTE_V0) {
            id = Integer.toUnsignedLong(cursor.readInt("the 4-byte schema id"));
        } else if (magic == SchemaId.MAGIC_BYTE_V1) {
            guid = cursor.readUuid("the 16-byte schema GUID");
        } else {
            throw cursor.error(String.format("the first byte is 0x%02x, not a Confluent magic byte (0x00 for a schema id, 0x01 for a GUID). %s",
                    magic, hint(headers)));
        }
        final var indexes = cursor.readMessageIndexes();
        return new ProtobufRecordHeader(id, guid, null, indexes, cursor.position(), cursor.remaining());
    }

    private static String hint(Headers headers) {
        if (headers != null) {
            for (final Header header : headers) {
                if (header.key().startsWith("apicurio.")) {
                    return "The record has the Kafka header " + header.key() + ": it was written by an Apicurio serializer.";
                }
            }
        }
        return "The record was not written by a Confluent serializer.";
    }
}
