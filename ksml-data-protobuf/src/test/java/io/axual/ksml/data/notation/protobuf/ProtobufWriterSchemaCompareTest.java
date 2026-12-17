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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ProtobufWriterSchemaCompareTest {
    private static Descriptor order(String syntax, String body) {
        final var proto = "syntax = \"" + syntax + "\";\npackage pp.compare;\n"
                + "enum Color { COLOR_UNKNOWN = 0; RED = 1; }\nenum Shade { SHADE_UNKNOWN = 0; DARK = 1; }\n"
                + "message Order { " + body + " }\n";
        return ProtoFileParser.parse(Map.of("compare.proto", proto), "compare.proto").findMessageTypeByName("Order");
    }

    private static ProtobufWriterSchemaCompare.Result compare(String writer, String local) {
        return ProtobufWriterSchemaCompare.compare(order("proto3", writer), order("proto3", local));
    }

    @ParameterizedTest(name = "{0} read as {1}: safe={2}")
    @CsvSource({
            "int32, int64, true",
            "int64, int32, false",
            "uint32, uint64, true",
            "uint32, int64, true",
            "uint32, int32, false",
            "bool, int32, true",
            "int32, bool, false",
            "sint32, sint64, true",
            "sint32, int32, false",
            "int32, sint32, false",
            "fixed32, uint32, false",
            "string, bytes, true",
            "bytes, string, false",
            "float, double, false",
            "Color, int32, true",
            "int32, Color, true",
            "Color, Shade, true",
    })
    void comparesTypes(String writer, String local, boolean safe) {
        final var result = compare(writer + " v = 1;", local + " v = 1;");

        assertThat(result.difference() == null).isEqualTo(safe);
        if (!safe) assertThat(result.difference()).contains("field 'v'");
    }

    @Test
    void readsANewFieldAndTellsAboutIt() {
        final var result = compare("string id = 1; string note = 2;", "string id = 1;");

        assertThat(result.difference()).isNull();
        assertThat(result.newFields()).isTrue();
    }

    @Test
    void readsARemovedOrRenamedField() {
        assertThat(compare("string id = 1;", "string id = 1; string note = 2;").difference()).isNull();
        assertThat(compare("string id = 1;", "string key = 1;").difference()).isNull();
    }

    @Test
    void failsOnANameWithAnotherNumber() {
        assertThat(compare("string id = 2;", "string id = 1;").difference()).contains("field 'id': the producer has number 2");
    }

    @Test
    void failsOnTwoWriterFieldsInOneLocalOneof() {
        assertThat(compare("string a = 1; string b = 2;", "oneof c { string a = 1; string b = 2; }").difference())
                .contains("are both in the local oneof 'c'");
        assertThat(compare("oneof c { string a = 1; string b = 2; }", "oneof c { string a = 1; string b = 2; }").difference()).isNull();
    }

    @Test
    void failsOnAnEnumValueWithAnotherNumber() {
        final var writer = ProtoFileParser.parse(Map.of("e.proto", "syntax = \"proto3\"; package pp.e; enum E { E0 = 0; A = 1; B = 2; } message Order { E v = 1; }"), "e.proto")
                .findMessageTypeByName("Order");
        final var local = ProtoFileParser.parse(Map.of("e.proto", "syntax = \"proto3\"; package pp.e; enum E { E0 = 0; A = 2; } message Order { E v = 1; }"), "e.proto")
                .findMessageTypeByName("Order");

        assertThat(ProtobufWriterSchemaCompare.compare(writer, local).difference()).contains("enum value A has number 1");
    }

    @Test
    void failsOnPresenceThatTheLocalFieldDoesNotHave() {
        assertThat(compare("optional int32 v = 1;", "int32 v = 1;").difference()).contains("has presence");
        assertThat(compare("int32 v = 1;", "optional int32 v = 1;").difference()).isNull();
    }

    @Test
    void failsOnARepeatedFieldReadAsASingleField() {
        assertThat(compare("repeated int32 v = 1;", "int32 v = 1;").difference()).contains("repeated int32");
    }

    @Test
    void comparesNestedMessagesAndMaps() {
        assertThat(compare("message In { int64 x = 1; } In v = 1;", "message In { int32 x = 1; } In v = 1;").difference())
                .contains("field 'v.x'");
        assertThat(compare("map<string, int64> v = 1;", "map<string, int32> v = 1;").difference()).contains("field 'v[value]'");
        assertThat(compare("map<string, int32> v = 1;", "map<string, int64> v = 1;").difference()).isNull();
    }

    @Test
    void failsOnAnotherMessageName() {
        final var other = ProtoFileParser.parse(Map.of("o.proto", "syntax = \"proto3\"; package pp.other; message Order { string id = 1; }"), "o.proto")
                .findMessageTypeByName("Order");

        assertThat(ProtobufWriterSchemaCompare.compare(other, order("proto3", "string id = 1;")).difference())
                .contains("the producer wrote message pp.other.Order");
    }

    @Test
    void stopsAtRecursiveMessages() {
        assertThat(compare("Order parent = 1;", "Order parent = 1;").difference()).isNull();
    }

    @Test
    void comparesStoredDataWithTheWordsOfTheOldProto() {
        final var result = ProtobufWriterSchemaCompare.compareStored(order("proto3", "int32 total = 1;"), order("proto3", "sint32 total = 1;"));

        assertThat(result.difference()).contains("field 'total'").contains("the old .proto").doesNotContain("producer");
    }

    @Test
    void listsTheRenamedFields() {
        final var result = ProtobufWriterSchemaCompare.compareStored(
                order("proto3", "message In { string a = 1; } In in = 1; string id = 2;"),
                order("proto3", "message In { string b = 1; } In in = 1; string key = 2;"));

        assertThat(result.difference()).isNull();
        assertThat(result.renamed()).containsExactlyInAnyOrder("in.a -> in.b", "id -> key");
    }

    @Test
    void failsOnAnotherStoredMessageName() {
        final var other = ProtoFileParser.parse(Map.of("o.proto", "syntax = \"proto3\"; package pp.other; message Order { string id = 1; }"), "o.proto")
                .findMessageTypeByName("Order");

        assertThat(ProtobufWriterSchemaCompare.compareStored(other, order("proto3", "string id = 1;")).difference())
                .isEqualTo("the old .proto has message pp.other.Order and the local .proto has message pp.compare.Order");
    }
}
