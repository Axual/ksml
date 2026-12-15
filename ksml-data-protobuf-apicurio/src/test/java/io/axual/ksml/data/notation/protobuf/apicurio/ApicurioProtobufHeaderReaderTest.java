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

import io.axual.ksml.data.notation.protobuf.ProtobufHeaderException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApicurioProtobufHeaderReaderTest {
    private final ApicurioProtobufHeaderReader reader = new ApicurioProtobufHeaderReader(false);

    // Magic byte, 4-byte content id, the type ref with the name, then the message
    private static byte[] recordBytes(int contentId, byte[] nameBytes, byte... message) {
        final var out = new ByteArrayOutputStream();
        out.write(0);
        out.write(contentId >>> 24);
        out.write(contentId >>> 16);
        out.write(contentId >>> 8);
        out.write(contentId);
        out.write(nameBytes.length + 2);
        out.write(0x0a);
        out.write(nameBytes.length);
        out.writeBytes(nameBytes);
        out.writeBytes(message);
        return out.toByteArray();
    }

    private static byte[] recordBytes(int contentId, String name, byte... message) {
        return recordBytes(contentId, name.getBytes(StandardCharsets.UTF_8), message);
    }

    @Test
    void readsTheContentIdAndTheMessageName() {
        final var data = recordBytes(0x01020304, "Sensor", (byte) 0x0a, (byte) 0x01, (byte) 0x41);

        final var header = reader.read(data, null);

        assertThat(header.schemaId()).isEqualTo(0x01020304L);
        assertThat(header.messageName()).isEqualTo("Sensor");
        assertThat(header.messageIndexes()).isNull();
        assertThat(header.payloadOffset()).isEqualTo(data.length - 3);
        assertThat(header.payloadLength()).isEqualTo(3);
    }

    @Test
    void readsMessageIndexesWithTheConfluentWireFormat() {
        final var indexReader = new ApicurioProtobufHeaderReader(false, true);
        // [1, 0] as a zigzag count and zigzag indexes, then the message
        final var nested = indexReader.read(new byte[]{0, 0, 0, 0, 7, 0x04, 0x02, 0x00, 0x0a, 0x01, 0x41}, null);
        assertThat(nested.schemaId()).isEqualTo(7L);
        assertThat(nested.messageName()).isNull();
        assertThat(nested.messageIndexes()).containsExactly(1, 0);
        assertThat(nested.payloadOffset()).isEqualTo(8);
        assertThat(nested.payloadLength()).isEqualTo(3);
        // The single byte 00 and the long form 02 00 both mean the first message
        assertThat(indexReader.read(new byte[]{0, 0, 0, 0, 7, 0x00, 0x0a, 0x01, 0x41}, null).messageIndexes()).containsExactly(0);
        assertThat(indexReader.read(new byte[]{0, 0, 0, 0, 7, 0x02, 0x00, 0x0a, 0x01, 0x41}, null).messageIndexes()).containsExactly(0);
    }

    @Test
    void failsOnATypeRefWithTheConfluentWireFormat() {
        final var indexReader = new ApicurioProtobufHeaderReader(true, true);
        final var data = recordBytes(5, "Sensor", (byte) 0x0a, (byte) 0x01, (byte) 0x41);
        assertThatThrownBy(() -> indexReader.read(data, null))
                .isInstanceOf(ProtobufHeaderException.class)
                .hasMessageContaining("Apicurio Protobuf record key");
    }

    @Test
    void readsAnEmptyMessage() {
        final var header = reader.read(recordBytes(5, "Sensor"), null);
        assertThat(header.payloadLength()).isZero();
    }

    @Test
    void failsWithoutTheMagicByteAndNamesTheProducerSettings() {
        assertThatThrownBy(() -> reader.read(new byte[]{0x0a, 0x01, 0x41}, null))
                .isInstanceOf(ProtobufHeaderException.class)
                .hasMessageContaining("Apicurio Protobuf record value (3 bytes): the first byte is 0x0a, not the magic byte 0x00")
                .hasMessageContaining("apicurio.registry.headers.enabled=false")
                .hasMessageContaining("Default4ByteIdHandler");
    }

    @Test
    void namesTheApicurioHeaderWhenTheIdIsInAHeader() {
        final var headers = new RecordHeaders().add("apicurio.value.contentId", new byte[8]);
        assertThatThrownBy(() -> reader.read(new byte[]{0x02, 0x0a}, headers))
                .hasMessageContaining("the Kafka header apicurio.value.contentId");
    }

    @Test
    void namesTheConfluentHeader() {
        final var headers = new RecordHeaders().add("__value_schema_id", new byte[17]);
        assertThatThrownBy(() -> reader.read(new byte[]{0x02, 0x0a}, headers))
                .hasMessageContaining("read it with confluent_protobuf");
    }

    @Test
    void failsOnContentIdZero() {
        final var data = new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 7};
        assertThatThrownBy(() -> reader.read(data, null))
                .isInstanceOf(ProtobufHeaderException.class)
                .hasMessageContaining("the 4-byte content id is 0")
                .hasMessageContaining("8-byte id");
    }

    @Test
    void failsOnARecordThatIsTooShort() {
        assertThatThrownBy(() -> reader.read(new byte[]{0, 0, 1}, null))
                .hasMessageContaining("too short for the 4-byte content id");
    }

    @Test
    void failsOnConfluentMessageIndexesAfterTheId() {
        // A Confluent index list of [0] is a single 00, which is an empty type ref
        final var data = new byte[]{0, 0, 0, 0, 1, 0, 0x0a, 0x01, 0x41};
        assertThatThrownBy(() -> reader.read(data, null))
                .hasMessageContaining("the message name at offset 5 is empty")
                .hasMessageContaining("send-indexes")
                .hasMessageContaining("set wireFormat: confluent");
    }

    @Test
    void namesWireFormatWhenAConfluentReaderGetsTheApicurioFormat() {
        final var indexReader = new ApicurioProtobufHeaderReader(false, true);
        // The type ref length 7 reads as the zigzag index count -4
        final var data = recordBytes(1, "Order");
        assertThatThrownBy(() -> indexReader.read(data, null))
                .isInstanceOf(ProtobufHeaderException.class)
                .hasMessageContaining("not message indexes")
                .hasMessageEndingWith("The topic may have the Apicurio wire format: then remove wireFormat from this notation");
    }

    @Test
    void failsOnATypeRefWithoutTheNameField() {
        final var data = new byte[]{0, 0, 0, 0, 1, 2, 0x12, 0x00};
        assertThatThrownBy(() -> reader.read(data, null))
                .hasMessageContaining("starts with 0x12, not with 0x0a");
    }

    @Test
    void failsOnATypeRefLongerThanTheRecord() {
        final var data = new byte[]{0, 0, 0, 0, 1, 20, 0x0a, 0x01, 0x41};
        assertThatThrownBy(() -> reader.read(data, null))
                .hasMessageContaining("has length 20, but only 3 bytes are left");
    }

    @Test
    void failsOnANameThatIsNotUtf8() {
        final var data = recordBytes(1, new byte[]{(byte) 0xff, (byte) 0xfe});
        assertThatThrownBy(() -> reader.read(data, null))
                .hasMessageContaining("is not UTF-8");
    }

    @Test
    void namesTheKeyInErrorsOfAKeyReader() {
        final var keyReader = new ApicurioProtobufHeaderReader(true);
        assertThatThrownBy(() -> keyReader.read(new byte[]{1}, null))
                .hasMessageContaining("Apicurio Protobuf record key");
    }
}
