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
import io.apicurio.registry.serde.protobuf.ProtobufSchemaParser;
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
    void keepsCustomOptionsExtendBlocksAndServices() {
        final var file = ProtoFileParser.parse(Map.of("shop.proto", SHOP), "shop.proto");
        final var text = parser.toProtoFileElement(file).toSchema();
        assertThat(text).contains("string id = 1 [(label) = \"key\"];", "extend .google.protobuf.FieldOptions {",
                "rpc Get (.shop.Order) returns (.shop.Order)");
    }

    @Test
    void registersApicuriosPrintForAFileWithoutCustomOptions() {
        final var plain = """
                syntax = "proto2";
                package plain;

                // An item
                message Item {
                  optional string id = 1 [json_name = "ident", deprecated = true];
                  optional Inner inner = 2;
                  optional bytes magic = 3 [default = "\\001\\377ab"];
                  repeated int32 counts = 4 [packed = true];
                  map<string, Inner> parts = 5;
                  oneof pick {
                    string a = 6;
                    State b = 7;
                  }
                  extensions 100 to 200;
                  message Inner {
                    optional int32 n = 1;
                  }
                }

                enum State {
                  option allow_alias = true;
                  NEW = 0;
                  FRESH = 0;
                }
                """;
        final var file = ProtoFileParser.parse(Map.of("plain.proto", plain), "plain.proto");
        final var printed = new ProtobufSchemaParser<>().toProtoFileElement(file).toSchema();
        assertThat(parser.toProtoFileElement(file).toSchema()).isEqualTo(printed)
                .contains("optional .plain.Item.Inner inner = 2;", "[default = \\001\\377ab]");
    }

    @Test
    void aCommentChangeKeepsTheRegisteredText() {
        final var withComment = SHOP.replace("message Order {", "// An order\nmessage Order {\n  // The id\n")
                .replace("extend .google.protobuf.FieldOptions {", "// A label\nextend google.protobuf.FieldOptions {\n  // Its text\n");
        final var before = parser.toProtoFileElement(ProtoFileParser.parse(Map.of("shop.proto", SHOP), "shop.proto")).toSchema();
        final var after = parser.toProtoFileElement(ProtoFileParser.parse(Map.of("shop.proto", withComment), "shop.proto")).toSchema();
        assertThat(after).isEqualTo(before).doesNotContain("An order", "The id", "A label", "Its text");
    }

    @Test
    void keepsCustomOptionsOnEveryKindOfElement() {
        final var options = """
                syntax = "proto3";
                package opts;

                import "google/protobuf/descriptor.proto";

                message Money {
                  int64 cents = 1;
                }

                extend google.protobuf.FileOptions { string owner = 50010; }
                extend google.protobuf.MessageOptions { Money price = 50011; }
                extend google.protobuf.FieldOptions { string label = 50012; }
                extend google.protobuf.OneofOptions { bool picked = 50013; }
                extend google.protobuf.EnumOptions { string kind = 50014; }
                extend google.protobuf.EnumValueOptions { string text = 50015; }

                option (owner) = "team";

                message Order {
                  option (price).cents = 5;
                  string id = 1 [(label) = "key", deprecated = true];
                  oneof pay {
                    option (picked) = true;
                    string card = 2 [(label) = "card"];
                  }
                  message Line {
                    string sku = 1 [(label) = "sku"];
                  }
                }

                enum State {
                  option (kind) = "state";
                  NEW = 0 [(text) = "new"];
                }
                """;
        final var text = parser.toProtoFileElement(ProtoFileParser.parse(Map.of("opts.proto", options), "opts.proto")).toSchema();
        assertThat(text).contains("option (owner) = \"team\";", "option (price).cents = 5;",
                "string id = 1 [", "deprecated = true", "(label) = \"key\"", "option (picked) = true;",
                "string card = 2 [(label) = \"card\"];", "string sku = 1 [(label) = \"sku\"];",
                "option (kind) = \"state\";", "NEW = 0 [(text) = \"new\"];",
                "extend .google.protobuf.MessageOptions {", ".opts.Money price = 50011;");
    }

    @Test
    void printsTheDescriptorWhenThereIsNoText() throws Exception {
        final var proto = FileDescriptorProto.newBuilder().setName("plain.proto").setPackage("plain").setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder().setName("Plain")).build();
        final var file = FileDescriptor.buildFrom(proto, new FileDescriptor[0]);
        assertThat(parser.toProtoFileElement(file).toSchema()).contains("message Plain");
    }
}
