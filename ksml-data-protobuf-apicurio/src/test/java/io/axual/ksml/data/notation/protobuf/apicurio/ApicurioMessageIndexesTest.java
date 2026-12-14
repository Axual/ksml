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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import io.apicurio.registry.resolver.ParsedSchemaImpl;
import io.apicurio.registry.serde.protobuf.MessageIndexesUtil;
import io.apicurio.registry.utils.protobuf.schema.ProtobufSchema;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufMessageIndexes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that {@link ProtobufMessageIndexes} computes the message indexes as the Apicurio serializer does.
 */
class ApicurioMessageIndexesTest {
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
    void matchesTheApicurioSerializer(String schemaName, String fullName) {
        final var text = "shop".equals(schemaName) ? SHOP : PACKAGE_CLASH;
        final var fileDescriptor = ProtoFileParser.parse(Map.of("main.proto", text), "main.proto");
        final var file = ProtobufMessageIndexes.parse("main.proto", text);
        final var schema = new ParsedSchemaImpl<ProtobufSchema>().setParsedSchema(new ProtobufSchema(fileDescriptor, file));
        final var message = DynamicMessage.getDefaultInstance(find(fileDescriptor.getMessageTypes(), fullName));

        assertThat(ProtobufMessageIndexes.serializerIndexes(file, fullName)).isEqualTo(MessageIndexesUtil.getMessageIndexes(schema, message));
    }

    private static Descriptor find(java.util.List<Descriptor> messages, String fullName) {
        for (final var message : messages) {
            if (message.getFullName().equals(fullName)) return message;
            final var nested = find(message.getNestedTypes(), fullName);
            if (nested != null) return nested;
        }
        return null;
    }
}
