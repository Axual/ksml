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

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Reads the parts of a record header from a byte array. When the bytes run out or are wrong, the error names the wire
 * format, the place and the offset. Used by the {@link ProtobufHeaderReader} implementations.
 */
public final class ProtobufHeaderCursor {
    private final String format;
    private final String where;
    private final byte[] data;
    private int pos;

    /**
     * @param format the wire format for error messages, for example "Confluent"
     * @param where  the place of the bytes for error messages, for example "record value"
     * @param data   the bytes to read
     */
    public ProtobufHeaderCursor(String format, String where, byte[] data) {
        this.format = format;
        this.where = where;
        this.data = data;
    }

    public int position() {
        return pos;
    }

    public int remaining() {
        return data.length - pos;
    }

    public ProtobufHeaderException error(String detail) {
        return new ProtobufHeaderException(format + " Protobuf " + where + " (" + data.length + " bytes): " + detail);
    }

    private void require(int count, String what) {
        if (remaining() < count) {
            throw error("too short for " + what + ": needs " + count + " bytes at offset " + pos + ", only " + remaining() + " left");
        }
    }

    public int readUnsignedByte(String what) {
        require(1, what);
        return data[pos++] & 0xff;
    }

    public int readInt(String what) {
        require(4, what);
        int result = 0;
        for (int i = 0; i < 4; i++) result = (result << 8) | (data[pos++] & 0xff);
        return result;
    }

    public UUID readUuid(String what) {
        require(16, what);
        long high = 0;
        for (int i = 0; i < 8; i++) high = (high << 8) | (data[pos++] & 0xff);
        long low = 0;
        for (int i = 0; i < 8; i++) low = (low << 8) | (data[pos++] & 0xff);
        return new UUID(high, low);
    }

    public byte[] readBytes(int count, String what) {
        require(count, what);
        final var result = new byte[count];
        System.arraycopy(data, pos, result, 0, count);
        pos += count;
        return result;
    }

    /**
     * Reads an unsigned varint of at most 5 bytes, as Protobuf writes a length.
     */
    public int readUnsignedVarint(String what) {
        final int start = pos;
        int result = 0;
        for (int shift = 0; shift < 35; shift += 7) {
            final int b = readUnsignedByte(what);
            result |= (b & 0x7f) << shift;
            if ((b & 0x80) == 0) return result;
        }
        throw error(what + " at offset " + start + " is a varint of more than 5 bytes");
    }

    /**
     * Reads a zigzag varint, as Confluent writes the message indexes.
     */
    public int readZigzagVarint(String what) {
        final int value = readUnsignedVarint(what);
        return (value >>> 1) ^ -(value & 1);
    }

    /**
     * Reads Confluent message indexes: a zigzag count, then that many zigzag indexes. A count of 0 means [0].
     */
    public List<Integer> readMessageIndexes() {
        final int start = pos;
        final int count = readZigzagVarint("the message index count");
        if (count < 0 || count > remaining()) {
            throw error("the message index count at offset " + start + " is " + count + ", which does not fit in the "
                    + remaining() + " bytes that are left; the bytes after the schema id are not message indexes");
        }
        if (count == 0) return List.of(0);
        final var result = new ArrayList<Integer>(count);
        for (int i = 0; i < count; i++) {
            final int index = readZigzagVarint("message index " + i);
            if (index < 0) throw error("message index " + i + " is negative (" + index + ")");
            result.add(index);
        }
        return List.copyOf(result);
    }
}
