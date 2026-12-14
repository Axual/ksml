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

import io.axual.ksml.data.exception.DataException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MagicByteCheckingDeserializerTest {
    private static final Deserializer<Object> ECHO = (topic, data) -> data == null ? null : "read " + data.length;

    @Test
    void passesARecordWithTheMagicByte() {
        final var deserializer = new MagicByteCheckingDeserializer("Avro", ECHO);
        assertThat(deserializer.deserialize("t", new RecordHeaders(), new byte[]{0, 0, 0, 0, 1, 2})).isEqualTo("read 6");
        assertThat(deserializer.deserialize("t", null)).isNull();
    }

    @Test
    void namesTheHeaderAndTheProducerSettings() {
        final var deserializer = new MagicByteCheckingDeserializer("Avro", ECHO);
        deserializer.configure(Map.of(), true);
        final var headers = new RecordHeaders().add("apicurio.value.globalId", new byte[8]);
        assertThatThrownBy(() -> deserializer.deserialize("t", headers, new byte[]{2, 6}))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Apicurio Avro record key (2 bytes): the first byte is 0x02, not the magic byte 0x00")
                .hasMessageContaining("Kafka header apicurio.value.globalId")
                .hasMessageContaining("apicurio.registry.headers.enabled=false, apicurio.registry.use-id=contentId and "
                        + "apicurio.registry.id-handler=io.apicurio.registry.serde.Default4ByteIdHandler");
    }

    @Test
    void stopsARecordWithTheIdInAHeaderAlsoWhenItStartsWithZero() {
        final var deserializer = new MagicByteCheckingDeserializer("Avro", ECHO);
        deserializer.configure(Map.of(), false);
        // An Avro union with null first starts with 0x00
        final var headers = new RecordHeaders().add("apicurio.value.contentId", new byte[8]);
        assertThatThrownBy(() -> deserializer.deserialize("t", headers, new byte[]{0, 4, 0x34, 0x32}))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Apicurio Avro record value (4 bytes) has the Kafka header apicurio.value.contentId")
                .hasMessageContaining("apicurio.registry.headers.enabled=false");
    }

    @Test
    void passesARecordWithAHeaderOfTheOtherSide() {
        final var deserializer = new MagicByteCheckingDeserializer("Avro", ECHO);
        deserializer.configure(Map.of(), false);
        final var headers = new RecordHeaders().add("apicurio.key.contentId", new byte[8]);
        assertThat(deserializer.deserialize("t", headers, new byte[]{0, 0, 0, 0, 1, 2})).isEqualTo("read 6");
    }

    @Test
    void stopsAnEmptyRecordWithoutHeaders() {
        final var deserializer = new MagicByteCheckingDeserializer("JSON Schema", ECHO);
        assertThatThrownBy(() -> deserializer.deserialize("t", new byte[0]))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Apicurio JSON Schema record value (0 bytes): the record value is empty")
                .hasMessageContaining("not written by an Apicurio serializer with apicurio.registry.headers.enabled=false");
    }
}
