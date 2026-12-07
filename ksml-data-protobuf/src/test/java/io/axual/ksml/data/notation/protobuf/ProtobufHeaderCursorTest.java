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

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufHeaderCursorTest {
    private static ProtobufHeaderCursor cursor(int... bytes) {
        final var data = new byte[bytes.length];
        for (int i = 0; i < bytes.length; i++) data[i] = (byte) bytes[i];
        return new ProtobufHeaderCursor("Test", "record value", data);
    }

    @Test
    void readsNumbersBigEndian() {
        final var cursor = cursor(0x00, 0x00, 0x01, 0x02, 0xff);
        assertThat(cursor.readInt("the id")).isEqualTo(258);
        assertThat(cursor.readUnsignedByte("the byte")).isEqualTo(255);
        assertThat(cursor.remaining()).isZero();
    }

    @Test
    void readsAUuid() {
        final var uuid = UUID.fromString("01020304-0506-0708-090a-0b0c0d0e0f10");
        final var cursor = cursor(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16);
        assertThat(cursor.readUuid("the guid")).isEqualTo(uuid);
    }

    @Test
    void readsVarints() {
        final var cursor = cursor(0xac, 0x02, 0x03);
        assertThat(cursor.readUnsignedVarint("the length")).isEqualTo(300);
        assertThat(cursor.readZigzagVarint("the index")).isEqualTo(-2);
    }

    @Test
    void readsMessageIndexes() {
        assertThat(cursor(0x00).readMessageIndexes()).containsExactly(0);
        assertThat(cursor(0x04, 0x02, 0x06).readMessageIndexes()).isEqualTo(List.of(1, 3));
    }

    @Test
    void failsWhenTheBytesRunOut() {
        final var cursor = cursor(0x00, 0x01);
        assertThatThrownBy(() -> cursor.readInt("the 4-byte id"))
                .isInstanceOf(ProtobufHeaderException.class)
                .hasMessage("KSML data error: Test Protobuf record value (2 bytes): too short for the 4-byte id: needs 4 bytes at offset 0, only 2 left");
    }

    @Test
    void failsOnAVarintOfMoreThanFiveBytes() {
        final var cursor = cursor(0xff, 0xff, 0xff, 0xff, 0xff, 0x01);
        assertThatThrownBy(() -> cursor.readUnsignedVarint("the length"))
                .hasMessageContaining("the length at offset 0 is a varint of more than 5 bytes");
    }

    @Test
    void failsOnAnIndexCountThatDoesNotFit() {
        final var cursor = cursor(0x08, 0x02);
        assertThatThrownBy(cursor::readMessageIndexes)
                .hasMessageContaining("the message index count at offset 0 is 4");
    }
}
