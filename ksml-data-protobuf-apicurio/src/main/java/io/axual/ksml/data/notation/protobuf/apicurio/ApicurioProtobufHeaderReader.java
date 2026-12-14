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
import io.apicurio.registry.serde.kafka.config.KafkaSerdeConfig;
import io.axual.ksml.data.notation.protobuf.ProtobufHeaderCursor;
import io.axual.ksml.data.notation.protobuf.ProtobufHeaderException;
import io.axual.ksml.data.notation.protobuf.ProtobufHeaderReader;
import io.axual.ksml.data.notation.protobuf.ProtobufRecordHeader;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Reads the Apicurio wire format: the magic byte {@code 00}, a 4-byte content id (big endian), then the type ref (a
 * varint length and an Apicurio {@code Ref} message with the simple message name), then the message. With the Confluent
 * wire format the message indexes come after the content id instead of the type ref.
 *
 * <p>The schema id in a Kafka header, an 8-byte id and a global id are not supported.</p>
 */
public final class ApicurioProtobufHeaderReader implements ProtobufHeaderReader {
    private static final String FORMAT = "Apicurio";
    private static final String PRODUCER_SETTINGS = KafkaSerdeConfig.ENABLE_HEADERS + "=false, "
            + SerdeConfig.USE_ID + "=contentId and " + SerdeConfig.ID_HANDLER + "=io.apicurio.registry.serde.Default4ByteIdHandler";
    private static final String REF_HINT = "The bytes after the content id are not an Apicurio message name; the producer may have used "
            + SerdeConfig.SEND_TYPE_REF + "=false or " + SerdeConfig.SEND_INDEXES + "=true, or the topic has the Confluent wire format:"
            + " then set wireFormat: confluent on this notation.";
    private static final String INDEXES_HINT = ". The topic may have the Apicurio wire format: then remove wireFormat from this notation";

    private final String where;
    private final boolean messageIndexes;

    /**
     * @param isKey whether the reader is for record keys
     */
    public ApicurioProtobufHeaderReader(boolean isKey) {
        this(isKey, false);
    }

    /**
     * @param isKey          whether the reader is for record keys
     * @param messageIndexes whether the records have message indexes (the Confluent wire format) instead of a type ref
     */
    public ApicurioProtobufHeaderReader(boolean isKey, boolean messageIndexes) {
        this.where = isKey ? "record key" : "record value";
        this.messageIndexes = messageIndexes;
    }

    @Override
    public ProtobufRecordHeader read(byte[] data, Headers headers) {
        final var cursor = new ProtobufHeaderCursor(FORMAT, where, data);
        final int magic = cursor.readUnsignedByte("the magic byte");
        if (magic != 0) {
            throw cursor.error(String.format("the first byte is 0x%02x, not the magic byte 0x00. %s", magic, magicHint(headers)));
        }
        final int id = cursor.readInt("the 4-byte content id");
        if (id == 0) {
            throw cursor.error("the 4-byte content id is 0, but Apicurio ids start at 1. The record probably has an 8-byte id; "
                    + "the producer must use " + PRODUCER_SETTINGS + ".");
        }
        if (messageIndexes) {
            final List<Integer> indexes;
            try {
                indexes = cursor.readMessageIndexes();
            } catch (ProtobufHeaderException e) {
                throw new ProtobufHeaderException(e.detail() + INDEXES_HINT);
            }
            return new ProtobufRecordHeader(Integer.toUnsignedLong(id), null, null, indexes, cursor.position(), cursor.remaining());
        }
        final var name = readRef(cursor);
        return new ProtobufRecordHeader(Integer.toUnsignedLong(id), null, name, null, cursor.position(), cursor.remaining());
    }

    private static String readRef(ProtobufHeaderCursor cursor) {
        final int start = cursor.position();
        final var nameAt = "the message name at offset " + start;
        final int length = cursor.readUnsignedVarint("the length of the message name");
        if (length > cursor.remaining()) {
            throw cursor.error(nameAt + " has length " + length + ", but only " + cursor.remaining() + " bytes are left. " + REF_HINT);
        }
        if (length == 0) {
            throw cursor.error(nameAt + " is empty. " + REF_HINT);
        }
        final int end = cursor.position() + length;
        final int tag = cursor.readUnsignedByte("the message name");
        if (tag != 0x0a) {
            throw cursor.error(String.format("the message name at offset %d starts with 0x%02x, not with 0x0a. %s", start, tag, REF_HINT));
        }
        final int nameLength = cursor.readUnsignedVarint("the length of the message name");
        if (cursor.position() + nameLength != end) {
            throw cursor.error(nameAt + " (" + length + " bytes) does not hold exactly one name of " + nameLength + " bytes. " + REF_HINT);
        }
        final var name = cursor.readBytes(nameLength, "the message name");
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(name))
                    .toString();
        } catch (CharacterCodingException _) {
            throw cursor.error(nameAt + " is not UTF-8. " + REF_HINT);
        }
    }

    private static String magicHint(Headers headers) {
        if (headers != null) {
            for (final Header header : headers) {
                if (header.key().startsWith("apicurio.")) {
                    return "The record has the Kafka header " + header.key() + ": the producer wrote the schema id in a header, "
                            + "which KSML does not read. The producer must use " + PRODUCER_SETTINGS + ".";
                }
                if (header.key().equals("__value_schema_id") || header.key().equals("__key_schema_id")) {
                    return "The record has the Confluent header " + header.key() + ": read it with confluent_protobuf.";
                }
            }
        }
        return "The record was not written by an Apicurio serializer with " + PRODUCER_SETTINGS + ".";
    }
}
