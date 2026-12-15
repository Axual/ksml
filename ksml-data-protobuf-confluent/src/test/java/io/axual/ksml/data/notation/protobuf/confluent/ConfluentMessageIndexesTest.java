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

import io.axual.ksml.data.notation.protobuf.ProtobufMessageIndexes;
import io.confluent.kafka.schemaregistry.protobuf.MessageIndexes;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that {@link ProtobufMessageIndexes} computes and reads message indexes as the Confluent library does.
 */
class ConfluentMessageIndexesTest {
    private static final String SHOP = """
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
    private static final String PACKAGE_CLASH = """
            syntax = "proto3";
            package Order;
            message Item { string sku = 1; }
            message Order { string id = 1; }
            """;

    @ParameterizedTest
    @CsvSource({
            "shop, shop.Order",
            "shop, shop.Address",
            "shop, shop.Order.Item",
            "shop, shop.Order.Line",
            "clash, Order.Order",
            "clash, Order.Item",
    })
    void matchesTheConfluentLibrary(String schemaName, String fullName) {
        final var text = "shop".equals(schemaName) ? SHOP : PACKAGE_CLASH;
        final var schema = new ProtobufSchema(text);
        final var file = ProtobufMessageIndexes.parse("main.proto", text);

        final var confluentIndexes = schema.toMessageIndexes(fullName, false);
        final var indexes = ProtobufMessageIndexes.serializerIndexes(file, fullName);
        assertThat(indexes).isEqualTo(confluentIndexes.indexes());
        assertThat(ProtobufMessageIndexes.messageNameAt(file, indexes)).isEqualTo(schema.toMessageName(new MessageIndexes(indexes)));
    }
}
