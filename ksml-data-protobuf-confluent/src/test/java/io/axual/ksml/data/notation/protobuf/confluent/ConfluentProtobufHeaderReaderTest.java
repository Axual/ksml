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

import io.axual.ksml.data.notation.protobuf.ProtobufHeaderException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfluentProtobufHeaderReaderTest {
    private final ConfluentProtobufHeaderReader reader = new ConfluentProtobufHeaderReader(false);

    @Test
    void readsTheSchemaIdAndTheMessageIndexes() {
        // Magic byte, id 7, indexes [1, 3], then the message
        final var data = new byte[]{0, 0, 0, 0, 7, 0x04, 0x02, 0x06, 0x0a, 0x00};

        final var header = reader.read(data, null);

        assertThat(header.schemaId()).isEqualTo(7L);
        assertThat(header.schemaGuid()).isNull();
        assertThat(header.messageName()).isNull();
        assertThat(header.messageIndexes()).isEqualTo(List.of(1, 3));
        assertThat(header.payloadOffset()).isEqualTo(8);
        assertThat(header.payloadLength()).isEqualTo(2);
    }

    @Test
    void readsTheFirstMessageAsASingleZero() {
        final var header = reader.read(new byte[]{0, 0, 0, 0, 7, 0, 0x0a, 0x00}, null);
        assertThat(header.messageIndexes()).containsExactly(0);
        assertThat(header.payloadOffset()).isEqualTo(6);
    }

    @Test
    void readsTheSchemaGuidFromTheRecordHeader() {
        final var guid = UUID.fromString("01020304-0506-0708-090a-0b0c0d0e0f10");
        final var value = new byte[]{1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 0};
        final var headers = new RecordHeaders().add("__value_schema_id", value);
        final var data = new byte[]{0x0a, 0x00};

        final var header = reader.read(data, headers);

        assertThat(header.schemaGuid()).isEqualTo(guid);
        assertThat(header.schemaId()).isNull();
        assertThat(header.messageIndexes()).containsExactly(0);
        assertThat(header.payloadOffset()).isZero();
        assertThat(header.payloadLength()).isEqualTo(2);
    }

    @Test
    void ignoresTheRecordHeaderWhenTheIdIsInTheRecord() {
        final var headers = new RecordHeaders().add("__value_schema_id", new byte[]{9, 9});

        final var header = reader.read(new byte[]{0, 0, 0, 0, 7, 0, 0x0a, 0x00}, headers);

        assertThat(header.schemaId()).isEqualTo(7L);
    }

    @Test
    void usesTheKeyHeaderForKeys() {
        final var value = new byte[]{1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 0};
        final var headers = new RecordHeaders().add("__key_schema_id", value);

        final var header = new ConfluentProtobufHeaderReader(true).read(new byte[]{0x0a, 0x00}, headers);

        assertThat(header.schemaGuid()).isNotNull();
    }

    @Test
    void failsOnBytesLeftInTheRecordHeader() {
        final var value = new byte[]{1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 0, 5};
        final var headers = new RecordHeaders().add("__value_schema_id", value);
        assertThatThrownBy(() -> reader.read(new byte[]{0x0a, 0x00}, headers))
                .isInstanceOf(ProtobufHeaderException.class)
                .hasMessageContaining("1 bytes are left after the message indexes");
    }

    @Test
    void failsWithoutAMagicByte() {
        assertThatThrownBy(() -> reader.read(new byte[]{0x0a, 0x00}, null))
                .isInstanceOf(ProtobufHeaderException.class)
                .hasMessageContaining("Confluent Protobuf record value (2 bytes): the first byte is 0x0a, not a Confluent magic byte")
                .hasMessageContaining("not written by a Confluent serializer");
    }

    @Test
    void namesTheApicurioHeader() {
        final var headers = new RecordHeaders().add("apicurio.value.globalId", new byte[8]);
        assertThatThrownBy(() -> reader.read(new byte[]{0x0a, 0x00}, headers))
                .hasMessageContaining("written by an Apicurio serializer");
    }
}
