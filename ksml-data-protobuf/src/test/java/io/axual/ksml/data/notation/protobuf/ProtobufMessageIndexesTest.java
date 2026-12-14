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

import com.google.protobuf.Descriptors.Descriptor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ProtobufMessageIndexesTest {
    static final String SHOP = """
            syntax = "proto3";
            package shop;
            enum Kind { A = 0; }
            message Order {
              map<string, string> tags = 1;
              message Item { string sku = 1; }
              enum State { NEW = 0; }
              message Line { string id = 1; }
            }
            message Address { string street = 1; }
            """;
    // A package part with the name of a top-level message moves the serializer to that message
    static final String PACKAGE_CLASH = """
            syntax = "proto3";
            package Order;
            message Item { string sku = 1; }
            message Order { string id = 1; }
            """;

    private static final List<Integer> FIRST = List.of(0);

    @Test
    void computesTheIndexesOfTopLevelAndNestedMessages() {
        final var file = ProtobufMessageIndexes.parse("shop.proto", SHOP);

        assertThat(ProtobufMessageIndexes.serializerIndexes(file, "shop.Order")).isEqualTo(FIRST);
        assertThat(ProtobufMessageIndexes.serializerIndexes(file, "shop.Address")).containsExactly(1);
        assertThat(ProtobufMessageIndexes.serializerIndexes(file, "shop.Order.Item")).containsExactly(0, 0);
        assertThat(ProtobufMessageIndexes.serializerIndexes(file, "shop.Order.Line")).containsExactly(0, 1);
        assertThat(ProtobufMessageIndexes.serializerIndexes(file, "shop.Missing")).isEmpty();
    }

    @Test
    void findsTheMessageAtTheIndexes() {
        final var file = ProtobufMessageIndexes.parse("shop.proto", SHOP);

        assertThat(ProtobufMessageIndexes.messageNameAt(file, List.of())).isEqualTo("shop.Order");
        assertThat(ProtobufMessageIndexes.messageNameAt(file, FIRST)).isEqualTo("shop.Order");
        assertThat(ProtobufMessageIndexes.messageNameAt(file, List.of(1))).isEqualTo("shop.Address");
        assertThat(ProtobufMessageIndexes.messageNameAt(file, List.of(0, 1))).isEqualTo("shop.Order.Line");
        assertThat(ProtobufMessageIndexes.messageNameAt(file, List.of(2))).isNull();
        assertThat(ProtobufMessageIndexes.messageNameAt(file, List.of(1, 0))).isNull();
    }

    @Test
    void findsTheMessageWithoutAPackage() {
        final var file = ProtobufMessageIndexes.parse("plain.proto", "syntax = \"proto3\"; message A { } message B { }");

        assertThat(ProtobufMessageIndexes.messageNameAt(file, List.of(1))).isEqualTo("B");
        assertThat(ProtobufMessageIndexes.mismatch(file, "B")).isNull();
    }

    @Test
    void namesTheMessageThatAReaderFindsWhenAPackagePartIsAMessageName() {
        final var file = ProtobufMessageIndexes.parse("order.proto", PACKAGE_CLASH);

        assertThat(ProtobufMessageIndexes.mismatch(file, "Order.Order")).isNull();
        assertThat(ProtobufMessageIndexes.mismatch(file, "Order.Item"))
                .startsWith("the serializer writes the message indexes [1] for message Order.Item, but a reader finds message Order.Order")
                .endsWith("Rename the package or the message");
        assertThat(ProtobufMessageIndexes.mismatch(ProtobufMessageIndexes.parse("shop.proto", SHOP), "shop.Missing"))
                .contains("[] for message shop.Missing, but a reader finds message shop.Order");
    }

    @ParameterizedTest
    @CsvSource({"shop, shop.Order", "shop, shop.Address", "shop, shop.Order.Item", "shop, shop.Order.Line",
            "clash, Order.Item", "clash, Order.Order"})
    void checksALocalMessageAsTheRegisteredText(String schemaName, String fullName) {
        final var text = "shop".equals(schemaName) ? SHOP : PACKAGE_CLASH;
        final var message = find(ProtoFileParser.parse(Map.of("main.proto", text), "main.proto").getMessageTypes(), fullName);

        assertThat(ProtobufMessageIndexes.mismatch(message))
                .isEqualTo(ProtobufMessageIndexes.mismatch(ProtobufMessageIndexes.parse("main.proto", text), fullName));
    }

    @Test
    void namesTheMessageThatAReaderFindsForALocalMessage() {
        final var file = ProtoFileParser.parse(Map.of("main.proto", PACKAGE_CLASH), "main.proto");

        assertThat(ProtobufMessageIndexes.mismatch(file.findMessageTypeByName("Order"))).isNull();
        assertThat(ProtobufMessageIndexes.mismatch(file.findMessageTypeByName("Item")))
                .startsWith("the serializer writes the message indexes [1] for message Order.Item, but a reader finds message Order.Order");
    }

    private static Descriptor find(List<Descriptor> messages, String fullName) {
        for (final var message : messages) {
            if (message.getFullName().equals(fullName)) return message;
            final var nested = find(message.getNestedTypes(), fullName);
            if (nested != null) return nested;
        }
        return null;
    }
}
