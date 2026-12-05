package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - PROTOBUF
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

import com.google.protobuf.Message;

import java.nio.ByteBuffer;

/**
 * KSML's own header on internal topics and in state stores, which no registry reads. A value is the marker byte
 * {@code 02}, the 8-byte descriptor id and the message. A key is the marker byte {@code 02} and the message, so its
 * bytes change only when the key message changes. The bytes {@code 02} to {@code 07} can never start a Protobuf
 * message, so the reader accepts all of them and a later format can use another one.
 */
public final class ProtobufInternalHeader {
    public static final byte MARKER = 0x02;
    private static final int FIRST_MARKER = 0x02;
    private static final int LAST_MARKER = 0x07;

    private ProtobufInternalHeader() {
    }

    /**
     * Writes a message with the header.
     *
     * @param message      the message
     * @param descriptorId the descriptor id, written only for a value
     * @param isKey        whether the bytes are a record key
     * @return the bytes
     */
    public static byte[] write(Message message, long descriptorId, boolean isKey) {
        final var body = message.toByteArray();
        final var buffer = ByteBuffer.allocate(1 + (isKey ? 0 : Long.BYTES) + body.length);
        buffer.put(MARKER);
        if (!isKey) buffer.putLong(descriptorId);
        buffer.put(body);
        return buffer.array();
    }

    /**
     * Gives the reader of the header.
     *
     * @param isKey whether the reader reads record keys
     * @return the reader
     */
    public static ProtobufHeaderReader reader(boolean isKey) {
        final var where = isKey ? "record key" : "record value";
        return (data, headers) -> {
            final var cursor = new ProtobufHeaderCursor("KSML internal", where, data);
            final var marker = cursor.readUnsignedByte("the marker byte");
            if (marker < FIRST_MARKER || marker > LAST_MARKER) {
                throw cursor.error("the first byte is %02x, but KSML writes a marker byte from 02 to 07 on internal topics and in state stores".formatted(marker));
            }
            if (!isKey) cursor.readBytes(Long.BYTES, "the descriptor id");
            return new ProtobufRecordHeader(null, null, null, null, cursor.position(), cursor.remaining());
        };
    }
}
