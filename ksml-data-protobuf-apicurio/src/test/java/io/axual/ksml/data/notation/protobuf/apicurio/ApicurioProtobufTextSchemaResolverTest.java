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

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ApicurioProtobufTextSchemaResolverTest {
    private static final String SHOP = """
            syntax = "proto3";
            package shop;

            import "google/protobuf/descriptor.proto";

            extend google.protobuf.FieldOptions {
              string label = 50002;
            }

            message Order {
              string id = 1 [(label) = "key"];
            }

            service Orders {
              rpc Get(Order) returns (Order);
            }
            """;

    private final ApicurioProtobufTextSchemaResolver.TextSchemaParser parser = new ApicurioProtobufTextSchemaResolver.TextSchemaParser();

    @Test
    void registersTheTextKsmlRead() {
        final var file = ProtoFileParser.parse(Map.of("shop.proto", SHOP), "shop.proto");
        final var text = parser.toProtoFileElement(file).toSchema();
        assertThat(text).contains("string id = 1 [(label) = \"key\"];", "extend google.protobuf.FieldOptions {",
                "rpc Get (.shop.Order) returns (.shop.Order)");
    }

    @Test
    void printsTheDescriptorWhenThereIsNoText() throws Exception {
        final var proto = FileDescriptorProto.newBuilder().setName("plain.proto").setPackage("plain").setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder().setName("Plain")).build();
        final var file = FileDescriptor.buildFrom(proto, new FileDescriptor[0]);
        assertThat(parser.toProtoFileElement(file).toSchema()).contains("message Plain");
    }
}
