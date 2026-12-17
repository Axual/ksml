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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufDescriptorBytesTest {
    private static final Map<String, String> FILES = Map.of(
            "common/money.proto", "syntax = \"proto3\"; package pp.common; message Money { string currency = 1; int64 cents = 2; }",
            "order.proto", """
                    syntax = "proto3";
                    package pp.order;
                    import "common/money.proto";
                    import "google/protobuf/timestamp.proto";
                    message Order {
                      message Line { string sku = 1; pp.common.Money price = 2; }
                      string id = 1;
                      repeated Line lines = 2;
                      google.protobuf.Timestamp created = 3;
                    }
                    """);

    @Test
    void readsBackTheSameDescriptorWithItsImports() {
        final var order = ProtoFileParser.parse(FILES, "order.proto").findMessageTypeByName("Order");

        final var back = ProtobufDescriptorBytes.fromBytes(ProtobufDescriptorBytes.toBytes(order));

        assertThat(back.getFullName()).isEqualTo("pp.order.Order");
        assertThat(back.toProto()).isEqualTo(order.toProto());
        assertThat(ProtobufDescriptorIds.keep(back)).isEqualTo(ProtobufDescriptorIds.keep(order));
        assertThat(back.findFieldByName("lines").getMessageType().findFieldByName("price").getMessageType().getFullName())
                .isEqualTo("pp.common.Money");
    }

    @Test
    void readsBackANestedMessage() {
        final var line = ProtoFileParser.parse(FILES, "order.proto").findMessageTypeByName("Order").findNestedTypeByName("Line");

        final var back = ProtobufDescriptorBytes.fromBytes(ProtobufDescriptorBytes.toBytes(line));

        assertThat(back.getFullName()).isEqualTo("pp.order.Order.Line");
        assertThat(back.toProto()).isEqualTo(line.toProto());
    }

    @Test
    void failsOnBytesThatAreNoDescriptor() {
        assertThatThrownBy(() -> ProtobufDescriptorBytes.fromBytes(new byte[]{9, 9, 9}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ProtobufDescriptorBytes.fromBytes(new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void failsWhenTheMessageIsNotInTheFiles() {
        final var bytes = ProtobufDescriptorBytes.toBytes(ProtoFileParser.parse(FILES, "order.proto").findMessageTypeByName("Order"));
        // The name is written right after the format byte, as a length and UTF-8 text: change one letter of it
        final var text = new String(bytes, java.nio.charset.StandardCharsets.ISO_8859_1).replaceFirst("pp.order.Order", "pp.order.Ordex");

        final var changed = text.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1);
        assertThatThrownBy(() -> ProtobufDescriptorBytes.fromBytes(changed))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pp.order.Ordex");
    }
}
