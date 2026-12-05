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
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataEnum;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.EnumSchema;
import io.axual.ksml.data.schema.ListSchema;
import io.axual.ksml.data.schema.MapSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.EnumType;
import org.junit.jupiter.api.Test;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

class ProtobufDescriptorSchemaMapperTest {
    private static final Path DIR = resourceDir();
    private final ProtobufDescriptorSchemaMapper mapper = new ProtobufDescriptorSchemaMapper();

    @Test
    void anotherMessageWithTheSameFieldsIsNotAssignable() {
        final var proto = """
                syntax = "proto3";
                package pp.assign;
                message Order { string id = 1; }
                message Refund { string id = 1; }
                """;
        final var file = ProtoFileParser.parse(Map.of("assign.proto", proto), "assign.proto");
        final var order = mapper.toDataSchema(file.findMessageTypeByName("Order"));
        final var refund = mapper.toDataSchema(file.findMessageTypeByName("Refund"));
        final var orderAgain = new ProtobufDescriptorSchemaMapper().toDataSchema(file.findMessageTypeByName("Order"));

        assertThat(order.isAssignableFrom(orderAgain).isAssignable()).isTrue();
        assertThat(order.isAssignableFrom(refund).toString())
                .contains("Protobuf message pp.assign.Refund can not be written as Protobuf message pp.assign.Order");
        assertThat(order.isAssignableFrom(new StructSchema("x", "Plain", null, List.of(new StructSchema.Field("id", DataSchema.STRING_SCHEMA)), false)).isAssignable()).isTrue();
    }

    @Test
    void mapsAllScalarTypes() {
        final var proto = """
                syntax = "proto3";
                package pp.scalars;
                message Msg {
                  int32 i32 = 1; sint32 s32 = 2; sfixed32 sf32 = 3;
                  uint32 u32 = 4; fixed32 f32 = 5;
                  int64 i64 = 6; sint64 s64 = 7; sfixed64 sf64 = 8; uint64 u64 = 9; fixed64 f64 = 10;
                  float fl = 11; double db = 12; bool b = 13; string s = 14; bytes by = 15;
                }
                """;
        final var file = ProtoFileParser.parse(Map.of("scalars.proto", proto), "scalars.proto");
        final var schema = mapper.toDataSchema(file.findMessageTypeByName("Msg"));

        assertThat(schema.namespace()).isEqualTo("pp.scalars");
        assertThat(schema.name()).isEqualTo("Msg");
        assertThat(schema.additionalFieldsAllowed()).isFalse();
        for (final var name : new String[]{"i32", "s32", "sf32"})
            assertThat(schema.field(name).schema()).as(name).isEqualTo(DataSchema.INTEGER_SCHEMA);
        for (final var name : new String[]{"u32", "f32", "i64", "s64", "sf64", "u64", "f64"})
            assertThat(schema.field(name).schema()).as(name).isEqualTo(DataSchema.LONG_SCHEMA);
        assertThat(schema.field("fl").schema()).isEqualTo(DataSchema.FLOAT_SCHEMA);
        assertThat(schema.field("db").schema()).isEqualTo(DataSchema.DOUBLE_SCHEMA);
        assertThat(schema.field("b").schema()).isEqualTo(DataSchema.BOOLEAN_SCHEMA);
        assertThat(schema.field("s").schema()).isEqualTo(DataSchema.STRING_SCHEMA);
        assertThat(schema.field("by").schema()).isEqualTo(DataSchema.BYTES_SCHEMA);
        assertThat(schema.field("by").tag()).isEqualTo(15);
        assertThat(schema.fields()).allSatisfy(f -> {
            assertThat(f.required()).isFalse();
            assertThat(f.defaultValue()).isNull();
        });
    }

    @Test
    void keepsTheDescriptor() {
        final var descriptor = message("oneof.proto", "Msg");
        assertThat(mapper.toDataSchema(descriptor).descriptor()).isSameAs(descriptor);
    }

    @Test
    void mapsEnumsWithGapsAliasesAndNegativeNumbers() {
        final var schema = mapper.toDataSchema(message("enums.proto", "Msg"));

        final var status = (ProtobufEnumSchema) schema.field("s").schema();
        assertThat(status.fullName()).isEqualTo("pp.enums.Status");
        assertThat(status.symbols()).extracting(EnumSchema.Symbol::name, EnumSchema.Symbol::tag).containsExactly(
                tuple("STATUS_UNKNOWN", 0),
                tuple("STATUS_ACTIVE", 5),
                tuple("STATUS_RUNNING", 5),
                tuple("STATUS_DONE", 10),
                tuple("STATUS_NEG", -1));
        assertThat(status.defaultValue()).isNull();
        assertThat(status.acceptsUnknownNumbers()).isTrue();

        final var history = (ListSchema) schema.field("hist").schema();
        assertThat(history.valueSchema()).isSameAs(status);
    }

    @Test
    void mapsNestedMessagesAndEnums() {
        final var schema = mapper.toDataSchema(message("nested.proto", "L1"));

        final var l2 = (ProtobufStructSchema) schema.field("l2").schema();
        assertThat(l2.namespace()).isEqualTo("pp.nested.L1");
        assertThat(l2.name()).isEqualTo("L2");
        final var l3 = (StructSchema) l2.field("l3").schema();
        assertThat(l3.fullName()).isEqualTo("pp.nested.L1.L2.L3");
        assertThat(l2.field("e").schema()).isInstanceOf(ProtobufEnumSchema.class);
        assertThat(((EnumSchema) l2.field("e").schema()).fullName()).isEqualTo("pp.nested.L1.L2.E2");

        assertThat(schema.field("direct_l3").schema()).isSameAs(l3);
        assertThat(schema.field("direct_e3").schema()).isSameAs(l3.field("e").schema());
    }

    @Test
    void mapsMapsToTheirValueType() {
        final var schema = mapper.toDataSchema(message("maps.proto", "Msg"));

        assertThat(schema.field("by_string").schema()).isEqualTo(new MapSchema(DataSchema.INTEGER_SCHEMA));
        assertThat(schema.field("by_int").schema()).isEqualTo(new MapSchema(DataSchema.STRING_SCHEMA));
        assertThat(schema.field("by_bool").schema()).isEqualTo(new MapSchema(DataSchema.STRING_SCHEMA));
        final var byU64 = (MapSchema) schema.field("by_u64").schema();
        assertThat(((StructSchema) byU64.valueSchema()).fullName()).isEqualTo("pp.maps.Msg.Inner");
    }

    @Test
    void mapsEachOneofMemberAsOptionalField() {
        final var schema = mapper.toDataSchema(message("oneof.proto", "Msg"));

        assertThat(schema.fields()).extracting(StructSchema.Field::name).containsExactly("id", "email", "phone", "pager");
        assertThat(schema.field("email").schema()).isEqualTo(DataSchema.STRING_SCHEMA);
        assertThat(schema.field("pager").schema()).isEqualTo(DataSchema.LONG_SCHEMA);
        assertThat(schema.field("pager").tag()).isEqualTo(6);
        assertThat(schema.fields()).noneMatch(StructSchema.Field::required);
    }

    @Test
    void mapsProto3OptionalAsPlainField() {
        final var schema = mapper.toDataSchema(message("optional3.proto", "Msg"));

        assertThat(schema.fields()).extracting(StructSchema.Field::name).containsExactly("id", "note", "count");
        assertThat(schema.field("count").schema()).isEqualTo(DataSchema.INTEGER_SCHEMA);
        assertThat(schema.fields()).noneMatch(StructSchema.Field::required);
    }

    @Test
    void mapsTypesFromImportedFiles() {
        final var order = mapper.toDataSchema(message("import.proto", "Order"));
        assertThat(((StructSchema) order.field("price").schema()).fullName()).isEqualTo("pp.shop.common.Money");
        assertThat(((EnumSchema) order.field("level").schema()).fullName()).isEqualTo("pp.shop.common.Level");

        final var customer = mapper.toDataSchema(message("deepimport.proto", "Customer"));
        final var home = (StructSchema) customer.field("home").schema();
        assertThat(home.fullName()).isEqualTo("pp.shop.address.Address");
        assertThat(((StructSchema) home.field("since").schema()).fullName()).isEqualTo("google.protobuf.Timestamp");
        final var places = (ListSchema) customer.field("places").schema();
        assertThat(places.valueSchema()).isSameAs(home.field("geo").schema());
    }

    @Test
    void mapsWellKnownTypesAsPlainMessages() {
        final var schema = mapper.toDataSchema(message("wkt.proto", "Event"));

        final var at = (StructSchema) schema.field("at").schema();
        assertThat(at.fullName()).isEqualTo("google.protobuf.Timestamp");
        assertThat(at.field("seconds").schema()).isEqualTo(DataSchema.LONG_SCHEMA);
        assertThat(at.field("nanos").schema()).isEqualTo(DataSchema.INTEGER_SCHEMA);
        final var maybeCount = (StructSchema) schema.field("maybe_count").schema();
        assertThat(maybeCount.field("value").schema()).isEqualTo(DataSchema.LONG_SCHEMA);
        final var payload = (StructSchema) schema.field("payload").schema();
        assertThat(payload.fields()).extracting(StructSchema.Field::name).containsExactly("type_url", "value");
        assertThat(((StructSchema) schema.field("nothing").schema()).fields()).isEmpty();

        // Struct holds Value, and Value holds Struct and ListValue again
        final var attrs = (StructSchema) schema.field("attrs").schema();
        final var value = (StructSchema) ((MapSchema) attrs.field("fields").schema()).valueSchema();
        assertThat(value.fullName()).isEqualTo("google.protobuf.Value");
        assertCut((StructSchema) value.field("struct_value").schema(), "google.protobuf.Struct");
        final var listValue = (StructSchema) value.field("list_value").schema();
        assertCut((StructSchema) ((ListSchema) listValue.field("values").schema()).valueSchema(), "google.protobuf.Value");
        assertThat(value.field("null_value").schema()).isInstanceOf(ProtobufEnumSchema.class);
    }

    @Test
    void mapsProto2RequiredFieldsDefaultsAndClosedEnums() {
        final var schema = mapper.toDataSchema(message("proto2.proto", "Msg"));

        assertThat(schema.field("id").required()).isTrue();
        assertThat(schema.field("count").required()).isFalse();
        assertThat(schema.field("count").defaultValue()).isEqualTo(new DataInteger(42));
        assertThat(schema.field("label").defaultValue()).isEqualTo(new DataString("none"));
        assertThat(schema.field("ratio").defaultValue()).isEqualTo(new DataDouble(1.5));
        assertThat(((DataBytes) schema.field("raw").defaultValue()).value()).containsExactly('a', 1, 'b');
        final var color = (ProtobufEnumSchema) schema.field("color").schema();
        assertThat(color.acceptsUnknownNumbers()).isFalse();
        final var colorDefault = (DataEnum) schema.field("color").defaultValue();
        assertThat(colorDefault.value()).isEqualTo("GREEN");
        assertThat(((EnumType) colorDefault.type()).schema()).isSameAs(color);
        assertThat(schema.field("nums").schema()).isEqualTo(new ListSchema(DataSchema.INTEGER_SCHEMA));
        assertThat(schema.field("nums").defaultValue()).isNull();
        // Extensions are not part of the schema
        assertThat(schema.fields()).extracting(StructSchema.Field::name).doesNotContain("ext_note", "ext_codes");
    }

    @Test
    void mapsUnsignedDefaultsAsPositiveNumbers() {
        final var proto = """
                syntax = "proto2";
                message Msg {
                  optional uint32 u32 = 1 [default = 4294967295];
                  optional uint64 u64 = 2 [default = 7];
                }
                """;
        final var file = ProtoFileParser.parse(Map.of("unsigned.proto", proto), "unsigned.proto");
        final var schema = mapper.toDataSchema(file.findMessageTypeByName("Msg"));

        assertThat(schema.field("u32").defaultValue()).isEqualTo(new DataLong(4294967295L));
        assertThat(schema.field("u64").defaultValue()).isEqualTo(new DataLong(7L));
    }

    @Test
    void mapsFilesWithoutPackage() {
        final var schema = mapper.toDataSchema(message("nopackage.proto", "NoPkg"));

        assertThat(schema.namespace()).isNull();
        assertThat(schema.fullName()).isEqualTo("NoPkg");
        final var inner = (StructSchema) schema.field("inner").schema();
        assertThat(inner.namespace()).isEqualTo("NoPkg");
        assertThat(inner.fullName()).isEqualTo("NoPkg.Inner");
    }

    @Test
    void cutsRecursiveMessagesAtThePointOfRecursion() {
        final var node = mapper.toDataSchema(message("recursive.proto", "Node"));
        assertThat(node.additionalFieldsAllowed()).isFalse();
        assertThat(node.field("name").schema()).isEqualTo(DataSchema.STRING_SCHEMA);
        assertCut((StructSchema) node.field("parent").schema(), "pp.recursive.Node");
        assertCut((StructSchema) ((ListSchema) node.field("children").schema()).valueSchema(), "pp.recursive.Node");

        final var a = mapper.toDataSchema(message("recursive.proto", "A"));
        final var b = (StructSchema) a.field("b").schema();
        assertThat(b.fields()).hasSize(1);
        assertCut((StructSchema) b.field("a").schema(), "pp.recursive.A");
    }

    @Test
    void cutDoesNotDependOnTheOrderOfMapping() {
        final var proto = """
                syntax = "proto3";
                package pp.order;
                message Root { A a = 1; B b = 2; }
                message A { B b = 1; }
                message B { A a = 1; }
                """;
        final var file = ProtoFileParser.parse(Map.of("order.proto", proto), "order.proto");
        final var root = mapper.toDataSchema(file.findMessageTypeByName("Root"));

        // B is cut where it holds itself, not where it was cut while A was mapped
        final var b = (StructSchema) root.field("b").schema();
        final var a = (StructSchema) b.field("a").schema();
        assertThat(a.fields()).hasSize(1);
        assertCut((StructSchema) a.field("b").schema(), "pp.order.B");
    }

    private static void assertCut(StructSchema schema, String fullName) {
        assertThat(schema).isInstanceOf(ProtobufStructSchema.class);
        assertThat(schema.fullName()).isEqualTo(fullName);
        assertThat(schema.fields()).isEmpty();
        assertThat(schema.additionalFieldsAllowed()).isTrue();
        assertThat(((ProtobufStructSchema) schema).descriptor().getFullName()).isEqualTo(fullName);
    }

    private static Descriptor message(String file, String name) {
        return new ProtoFileParser(DIR).parse(file).findMessageTypeByName(name);
    }

    private static Path resourceDir() {
        try {
            return Path.of(ProtobufDescriptorSchemaMapperTest.class.getResource("/proto-parser/optional3.proto").toURI()).getParent();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
