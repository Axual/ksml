package io.axual.ksml.data.notation.protobuf;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf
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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ProtobufShapeMatchTest {
    private static final String ORDER = """
            syntax = "proto3";
            package pp.shape;
            message Order {
              string id = 1;
              Item item = 2;
              Status status = 3;
              oneof payment { string iban = 4; int64 card = 5; }
              map<string, int32> counts = 6;
              repeated int32 codes = 7;
              optional string note = 8;
            }
            message Item { string sku = 1; int32 count = 2; }
            enum Status { NEW = 0; DONE = 1; }
            """;

    private static Descriptor order(String proto) {
        return ProtoFileParser.parse(Map.of("shape.proto", proto), "shape.proto").findMessageTypeByName("Order");
    }

    private static String difference(String registered) {
        return ProtobufShapeMatch.firstDifference(order(ORDER), order(registered));
    }

    @Test
    void matchesWhenOnlyCommentsOrderOptionsOrFileNamesDiffer() {
        assertThat(difference(ORDER)).isNull();
        assertThat(ProtobufShapeMatch.firstDifference(order(ORDER),
                ProtoFileParser.parse(Map.of("other/name.proto", ORDER), "other/name.proto").findMessageTypeByName("Order"))).isNull();
        assertThat(difference("""
                // The order, as the owner registered it
                syntax = "proto3";
                package pp.shape;
                option java_package = "com.example";
                enum Status { NEW = 0; DONE = 1; }
                message Item { int32 count = 2; string sku = 1 [deprecated = true]; }
                message Order {
                  optional string note = 8;
                  repeated int32 codes = 7;
                  map<string, int32> counts = 6;
                  oneof payment { int64 card = 5; string iban = 4; }
                  Status status = 3;
                  Item item = 2;
                  string id = 1;
                }
                """)).isNull();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            string id = 1;          | bytes id = 1;           | field 1 (id) of message pp.shape.Order has type string in the local schema and bytes in the registered schema
            string id = 1;          | string order_id = 1;    | field 1 (id) of message pp.shape.Order is named order_id in the registered schema
            string id = 1;          | repeated string id = 1; | field 1 (id) of message pp.shape.Order is singular in the local schema and repeated in the registered schema
            string id = 1;          | optional string id = 1; | field 1 (id) of message pp.shape.Order has no field presence in the local schema, but in the registered schema
            string id = 1;          | string id = 9;          | field 1 (id) of message pp.shape.Order is not in the registered schema
            string id = 1;          | string id = 1; int32 extra = 9; | the registered schema has field 9 (extra) in message pp.shape.Order, which the local schema does not have
            int64 card = 5;         | sint64 card = 5;        | field 5 (card) of message pp.shape.Order has type int64 in the local schema and sint64 in the registered schema
            int32 count = 2;        | fixed32 count = 2;      | field 2 (count) of message pp.shape.Item has type int32 in the local schema and fixed32 in the registered schema
            DONE = 1;               | DONE = 2;               | enum value DONE = 1 of enum pp.shape.Status is not in the registered schema
            DONE = 1;               | DONE = 1; LATE = 2;     | the registered schema has enum value LATE = 2 in enum pp.shape.Status, which the local schema does not have
            map<string, int32> counts = 6; | repeated CountsEntry counts = 6; message CountsEntry { string key = 1; int32 value = 2; } | field 6 (counts) of message pp.shape.Order is a map in only one of the schemas
            repeated int32 codes = 7; | repeated int32 codes = 7 [packed = false]; | field 7 (codes) of message pp.shape.Order is packed in the local schema, but not in the registered schema
            """)
    void findsTheFirstDifference(String local, String registered, String expected) {
        assertThat(difference(ORDER.replace(local, registered))).isEqualTo(expected);
    }

    @Test
    void findsAFieldThatMovedIntoAOneof() {
        // A scalar field in a oneof has presence, so use a message field, which always has presence
        assertThat(difference(ORDER.replace("Item item = 2;", "oneof choice { Item item = 2; }")))
                .isEqualTo("field 2 (item) of message pp.shape.Order is in no oneof in the local schema and in oneof choice in the registered schema");
    }

    @Test
    void findsAnotherMessageName() {
        final var local = order(ORDER);
        final var registered = ProtoFileParser.parse(Map.of("shape.proto", ORDER.replace("package pp.shape;", "package pp.other;")), "shape.proto")
                .findMessageTypeByName("Order");

        assertThat(ProtobufShapeMatch.firstDifference(local, registered))
                .isEqualTo("the local schema has message pp.shape.Order where the registered schema has message pp.other.Order");
    }

    @Test
    void findsAnotherSyntax() {
        final var proto2 = """
                syntax = "proto2";
                package pp.shape;
                message Order { optional string id = 1; }
                """;
        final var proto3 = """
                syntax = "proto3";
                package pp.shape;
                message Order { optional string id = 1; }
                """;

        assertThat(ProtobufShapeMatch.firstDifference(order(proto3), order(proto2)))
                .isEqualTo("message pp.shape.Order has syntax proto3 in the local schema and proto2 in the registered schema");
    }

    @Test
    void stopsAtTypesThatReachThemselves() {
        final var tree = """
                syntax = "proto3";
                package pp.shape;
                message Order { string id = 1; repeated Order children = 2; }
                """;

        assertThat(ProtobufShapeMatch.firstDifference(order(tree), order(tree))).isNull();
        assertThat(ProtobufShapeMatch.firstDifference(order(tree), order(tree.replace("string id = 1;", "int32 id = 1;"))))
                .isEqualTo("field 1 (id) of message pp.shape.Order has type string in the local schema and int32 in the registered schema");
    }
}
