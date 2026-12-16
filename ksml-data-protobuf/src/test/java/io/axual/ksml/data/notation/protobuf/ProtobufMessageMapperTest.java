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

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.UnknownFieldSet;
import io.axual.ksml.data.object.DataBoolean;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataEnum;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataMap;
import io.axual.ksml.data.object.DataNull;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.data.object.DataUInt64;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.ListSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.schema.UnionSchema;
import io.axual.ksml.data.util.HiddenKeys;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufMessageMapperTest {
    private static final String PROTO = """
            syntax = "proto3";
            package pp.mapper;
            enum Color { COLOR_UNKNOWN = 0; RED = 1; GREEN = 2; }
            message Msg {
              string name = 1;
              optional int32 count = 2;
              uint32 u32 = 3;
              uint64 u64 = 4;
              bytes data = 5;
              Color color = 6;
              repeated Color colors = 7;
              map<uint32, string> by_u32 = 8;
              Inner inner = 9;
              repeated Inner inners = 10;
              oneof contact { string email = 11; int64 pager = 12; }
              message Inner { string v = 1; }
            }
            message Node {
              string name = 1;
              Node parent = 2;
            }
            """;
    private static final Descriptor MSG = ProtoFileParser.parse(Map.of("mapper.proto", PROTO), "mapper.proto").findMessageTypeByName("Msg");
    private static final Descriptor NODE = MSG.getFile().findMessageTypeByName("Node");
    private static final String ERROR = "KSML data error: ";

    private final ProtobufDescriptorSchemaMapper schemaMapper = new ProtobufDescriptorSchemaMapper();
    private final ProtobufMessageMapper mapper = new ProtobufMessageMapper();

    @Test
    void fieldsWithPresenceAreOnlyThereWhenSet() {
        final var struct = mapper.toDataObject(DynamicMessage.newBuilder(MSG).build(), schemaMapper.toDataSchema(MSG));

        assertThat(struct.get("name")).isEqualTo(new DataString(""));
        assertThat(struct.get("u32")).isEqualTo(new DataLong(0L));
        assertThat(struct.get("count")).isNull();
        assertThat(struct.get("inner")).isNull();
        assertThat(struct.get("email")).isNull();
        assertThat(struct.get("pager")).isNull();
        assertThat(((DataList) struct.get("colors")).size()).isZero();
    }

    @Test
    void readsUnsignedNumbersAsPositiveNumbers() {
        final var message = DynamicMessage.newBuilder(MSG)
                .setField(MSG.findFieldByName("u32"), -1)
                .setField(MSG.findFieldByName("u64"), -1L)
                .addRepeatedField(MSG.findFieldByName("by_u32"), entry(MSG.findFieldByName("by_u32").getMessageType(), -1, "max"))
                .build();
        final var struct = mapper.toDataObject(message, schemaMapper.toDataSchema(MSG));

        assertThat(struct.get("u32")).isEqualTo(new DataLong(4294967295L));
        assertThat(struct.get("u64")).isEqualTo(new DataUInt64(-1L));
        assertThat(((DataMap) struct.get("by_u32")).get("4294967295")).isEqualTo(new DataString("max"));
    }

    @Test
    void readsEnumsAndKeepsUnknownNumbersAsIntegers() {
        final var colors = MSG.findFieldByName("colors");
        final var colorType = MSG.findFieldByName("color").getEnumType();
        final var message = DynamicMessage.newBuilder(MSG)
                .setField(MSG.findFieldByName("color"), colorType.findValueByName("RED"))
                .addRepeatedField(colors, colorType.findValueByName("GREEN"))
                .addRepeatedField(colors, colorType.findValueByNumberCreatingIfUnknown(7))
                .build();
        final var struct = mapper.toDataObject(message, schemaMapper.toDataSchema(MSG));

        assertThat(struct.get("color")).isInstanceOf(DataEnum.class);
        assertThat(((DataEnum) struct.get("color")).value()).isEqualTo("RED");
        final var list = (DataList) struct.get("colors");
        assertThat(((DataEnum) list.get(0)).value()).isEqualTo("GREEN");
        assertThat(list.get(1)).isEqualTo(new DataInteger(7));
    }

    @Test
    void readsOneofMembersAsOptionalFields() {
        final var message = DynamicMessage.newBuilder(MSG).setField(MSG.findFieldByName("pager"), 42L).build();
        final var struct = mapper.toDataObject(message, schemaMapper.toDataSchema(MSG));

        assertThat(struct.get("pager")).isEqualTo(new DataLong(42L));
        assertThat(struct.get("email")).isNull();
    }

    @Test
    void readsMessagesBelowTheCutOfARecursiveSchema() {
        final var grandParent = DynamicMessage.newBuilder(NODE).setField(NODE.findFieldByName("name"), "c").build();
        final var parent = DynamicMessage.newBuilder(NODE).setField(NODE.findFieldByName("name"), "b")
                .setField(NODE.findFieldByName("parent"), grandParent).build();
        final var node = DynamicMessage.newBuilder(NODE).setField(NODE.findFieldByName("name"), "a")
                .setField(NODE.findFieldByName("parent"), parent).build();

        final var struct = mapper.toDataObject(node, schemaMapper.toDataSchema(NODE));

        final var second = (DataStruct) struct.get("parent");
        final var third = (DataStruct) second.get("parent");
        assertThat(third.get("name")).isEqualTo(new DataString("c"));
    }

    @Test
    void writesAndReadsTheSameMessage() {
        final var innerType = MSG.findFieldByName("inner").getMessageType();
        final var message = DynamicMessage.newBuilder(MSG)
                .setField(MSG.findFieldByName("name"), "n")
                .setField(MSG.findFieldByName("count"), 0)
                .setField(MSG.findFieldByName("u32"), -2)
                .setField(MSG.findFieldByName("data"), ByteString.copyFrom(new byte[]{1, 2}))
                .setField(MSG.findFieldByName("color"), MSG.findFieldByName("color").getEnumType().findValueByName("GREEN"))
                .addRepeatedField(MSG.findFieldByName("by_u32"), entry(MSG.findFieldByName("by_u32").getMessageType(), 3, "three"))
                .setField(MSG.findFieldByName("inner"), DynamicMessage.newBuilder(innerType).setField(innerType.findFieldByName("v"), "x").build())
                .addRepeatedField(MSG.findFieldByName("inners"), DynamicMessage.newBuilder(innerType).setField(innerType.findFieldByName("v"), "y").build())
                .setField(MSG.findFieldByName("email"), "a@b")
                .build();
        final var struct = mapper.toDataObject(message, schemaMapper.toDataSchema(MSG));
        assertThat(struct.get("data")).isEqualTo(new DataBytes(new byte[]{1, 2}));

        assertThat(mapper.toMessage(struct, MSG)).isEqualTo(message);
    }

    @Test
    void keepsUnknownFieldsOfTheSameMessage() {
        final var unknown = UnknownFieldSet.newBuilder()
                .mergeField(40, UnknownFieldSet.Field.newBuilder().addVarint(7).build())
                .build();
        final var message = DynamicMessage.newBuilder(MSG).setField(MSG.findFieldByName("name"), "n").setUnknownFields(unknown).build();
        final var struct = mapper.toDataObject(message, schemaMapper.toDataSchema(MSG));

        assertThat(struct.get(HiddenKeys.DESCRIPTOR)).isEqualTo(new DataLong(ProtobufDescriptorIds.keep(MSG)));
        assertThat(struct.get(HiddenKeys.UNKNOWN)).isEqualTo(new DataBytes(unknown.toByteArray()));
        assertThat(mapper.toMessage(struct, MSG).getUnknownFields()).isEqualTo(unknown);

        final var plain = new DataStruct();
        plain.put("name", new DataString("n"));
        plain.put(HiddenKeys.UNKNOWN, struct.get(HiddenKeys.UNKNOWN));
        assertThat(mapper.toMessage(plain, MSG).getUnknownFields().asMap()).isEmpty();
    }

    @Test
    void readsAnUnknownNumberAsTheFieldThatTheMessageNowHas() {
        final var unknown = UnknownFieldSet.newBuilder()
                .mergeField(1, UnknownFieldSet.Field.newBuilder().addLengthDelimited(ByteString.copyFromUtf8("old")).build())
                .build();
        final var struct = new DataStruct();
        struct.put(HiddenKeys.DESCRIPTOR, new DataLong(ProtobufDescriptorIds.keep(MSG)));
        struct.put(HiddenKeys.UNKNOWN, new DataBytes(unknown.toByteArray()));

        assertThat(mapper.toMessage(struct, MSG).getField(MSG.findFieldByName("name"))).isEqualTo("old");
        struct.put("name", new DataString("new"));
        assertThat(mapper.toMessage(struct, MSG).getField(MSG.findFieldByName("name"))).isEqualTo("new");
    }

    @Test
    void failsOnUnknownFieldsThatAreNotBytes() {
        final var struct = new DataStruct();
        struct.put(HiddenKeys.DESCRIPTOR, new DataLong(ProtobufDescriptorIds.keep(MSG)));
        struct.put(HiddenKeys.UNKNOWN, new DataString("x"));

        assertThatThrownBy(() -> mapper.toMessage(struct, MSG)).hasMessageContaining("@unknown must hold bytes");
    }

    @Test
    void writesAPlainStructByFieldName() {
        final var struct = new DataStruct();
        struct.put("name", new DataString("n"));
        struct.put("u32", new DataInteger(5));
        struct.put("color", new DataString("RED"));
        struct.put("@type", new DataString("skipped"));

        final var message = mapper.toMessage(struct, MSG);

        assertThat(message.getField(MSG.findFieldByName("name"))).isEqualTo("n");
        assertThat(message.getField(MSG.findFieldByName("u32"))).isEqualTo(5);
        assertThat(((EnumValueDescriptor) message.getField(MSG.findFieldByName("color"))).getName()).isEqualTo("RED");
    }

    @Test
    void writesAFieldByItsJsonName() {
        final var struct = new DataStruct();
        struct.put("byU32", map("1", new DataString("one")));

        final var message = mapper.toMessage(struct, MSG);

        assertThat(message.getRepeatedFieldCount(MSG.findFieldByName("by_u32"))).isEqualTo(1);
    }

    @Test
    void failsWhenTheDataHasTheFieldNameAndTheJsonName() {
        final var struct = new DataStruct();
        struct.put("by_u32", map("1", new DataString("one")));
        struct.put("byU32", map("2", new DataString("two")));

        assertThatThrownBy(() -> mapper.toMessage(struct, MSG))
                .isInstanceOf(ProtobufWriteException.class)
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg, field 'by_u32': the data has both 'byU32' and 'by_u32', so KSML can not know which one to write");
    }

    @Test
    void failsToWriteAValueOfTheWrongType() {
        final var struct = new DataStruct();
        struct.put("name", new DataInteger(1));

        assertThatThrownBy(() -> mapper.toMessage(struct, MSG))
                .isInstanceOf(ProtobufWriteException.class)
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg, field 'name': can not write integer to a field of type string");
    }

    @Test
    void neverChangesTheKindOfAValue() {
        assertWriteFails("name", new DataDouble(1.5), "field 'name': can not write double to a field of type string");
        assertWriteFails("name", new DataBoolean(true), "field 'name': can not write boolean to a field of type string");
        assertWriteFails("name", new DataList(), "field 'name': can not write list to a field of type string");
        assertWriteFails("name", map("a", new DataString("b")), "field 'name': can not write map to a field of type string");
        assertWriteFails("name", new DataStruct(), "field 'name': can not write struct to a field of type string");
        assertWriteFails("name", new DataTuple(new DataString("a")), "field 'name': can not write tuple to a field of type string");
        assertWriteFails("inner", new DataList(), "field 'inner': can not write list as message pp.mapper.Msg.Inner");
        assertWriteFails("count", new DataDouble(1.5), "field 'count': can not write double to a field of type int32");
        assertWriteFails("count", new DataDouble(3.0), "field 'count': can not write double to a field of type int32");
        assertWriteFails("count", new DataBoolean(true), "field 'count': can not write boolean to a field of type int32");
        assertWriteFails("count", new DataString("5"), "field 'count': can not write string to a field of type int32");
        assertWriteFails("data", new DataString("abc!"), "field 'data': can not write string to a field of type bytes: the text is not valid base64");
        assertWriteFails("data", new DataInteger(1), "field 'data': can not write integer to a field of type bytes");
        assertWriteFails("color", new DataString("PURPLE"), "field 'color': 'PURPLE' is not a value of enum pp.mapper.Color");

        final var kinds = ProtoFileParser.parse(Map.of("kinds.proto", """
                syntax = "proto3";
                package pp.kinds;
                message Kinds { bool flag = 1; double d = 2; float f = 3; }
                """), "kinds.proto").findMessageTypeByName("Kinds");
        final var number = new DataStruct();
        number.put("flag", new DataInteger(1));
        assertThatThrownBy(() -> mapper.toMessage(number, kinds))
                .hasMessage(ERROR + "Protobuf message pp.kinds.Kinds, field 'flag': can not write integer to a field of type bool");
        final var text = new DataStruct();
        text.put("flag", new DataString("true"));
        assertThatThrownBy(() -> mapper.toMessage(text, kinds))
                .hasMessage(ERROR + "Protobuf message pp.kinds.Kinds, field 'flag': can not write string to a field of type bool");
        final var doubleText = new DataStruct();
        doubleText.put("d", new DataString("abc"));
        assertThatThrownBy(() -> mapper.toMessage(doubleText, kinds))
                .hasMessage(ERROR + "Protobuf message pp.kinds.Kinds, field 'd': can not write string to a field of type double");

        final var floatText = new DataStruct();
        floatText.put("f", new DataString("nan"));
        assertThatThrownBy(() -> mapper.toMessage(floatText, kinds))
                .hasMessage(ERROR + "Protobuf message pp.kinds.Kinds, field 'f': can not write string to a field of type float");

        final var special = new DataStruct();
        special.put("d", new DataString("NaN"));
        special.put("f", new DataString("-Infinity"));
        final var specialMessage = mapper.toMessage(special, kinds);
        assertThat(specialMessage.getField(kinds.findFieldByName("d"))).isEqualTo(Double.NaN);
        assertThat(specialMessage.getField(kinds.findFieldByName("f"))).isEqualTo(Float.NEGATIVE_INFINITY);

        final var ints = new DataStruct();
        ints.put("d", new DataInteger(2));
        ints.put("f", new DataLong(3L));
        final var message = mapper.toMessage(ints, kinds);
        assertThat(message.getField(kinds.findFieldByName("d"))).isEqualTo(2.0);
        assertThat(message.getField(kinds.findFieldByName("f"))).isEqualTo(3.0f);
        final var small = new DataStruct();
        small.put("count", new DataLong(7L));
        assertThat(mapper.toMessage(small, MSG).getField(MSG.findFieldByName("count"))).isEqualTo(7);
    }

    @Test
    void writesBase64TextToABytesField() {
        final var struct = new DataStruct();
        struct.put("data", new DataString(Base64.getEncoder().encodeToString(new byte[]{0, 1, -1})));
        assertThat(mapper.toMessage(struct, MSG).getField(MSG.findFieldByName("data"))).isEqualTo(ByteString.copyFrom(new byte[]{0, 1, -1}));

        final var empty = new DataStruct();
        empty.put("data", new DataString(""));
        assertThat(mapper.toMessage(empty, MSG).getField(MSG.findFieldByName("data"))).isEqualTo(ByteString.EMPTY);
    }

    @Test
    void failsOnFieldsThatTheMessageDoesNotHave() {
        final var inner = new DataStruct();
        inner.put("v", new DataString("x"));
        inner.put("w", new DataString("typo"));
        final var struct = new DataStruct();
        struct.put("inner", inner);

        assertThatThrownBy(() -> mapper.toMessage(struct, MSG))
                .isInstanceOf(ProtobufWriteException.class)
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg, field 'inner': message pp.mapper.Msg.Inner has no fields [w]")
                .extracting(e -> ((ProtobufWriteException) e).reason()).isEqualTo(ProtobufWriteException.REASON_EXTRA_FIELD);

        final var top = new DataStruct();
        top.put("nmae", new DataString("typo"));
        assertThatThrownBy(() -> mapper.toMessage(top, MSG))
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg has no fields [nmae]");
    }

    @Test
    void dropsFieldsThatTheMessageDoesNotHaveWhenSetToDrop() {
        final var warnings = new ArrayList<String>();
        final var counted = new ArrayList<Map<String, String>>();
        final var dropping = new ProtobufMessageMapper(new ProtobufDroppedExtraFields("protobuf_lenient",
                (name, tags) -> counted.add(tags), () -> 0L, warnings::add));
        final var inner = new DataStruct();
        inner.put("v", new DataString("x"));
        inner.put("w", new DataString("extra"));
        final var struct = new DataStruct();
        struct.put("name", new DataString("n"));
        struct.put("cnt", new DataInteger(3));
        struct.put("inner", inner);

        final var message = dropping.toMessage(struct, MSG);
        dropping.check(struct, MSG);

        assertThat(message.getField(MSG.findFieldByName("name"))).isEqualTo("n");
        assertThat(message.getUnknownFields().asMap()).isEmpty();
        assertThat(warnings).containsExactly("Notation protobuf_lenient dropped the fields [cnt, inner.w], "
                + "because Protobuf message pp.mapper.Msg does not have them (extraFields: drop)");
        assertThat(counted).containsExactly(Map.of("target", "pp.mapper.Msg", "notation", "protobuf_lenient", "reason", "extra-field"));
    }

    @Test
    void logsDroppedFieldsInListsAndMapsAsOnePatternWithoutIndexesOrKeys() {
        final var order = ProtoFileParser.parse(Map.of("order.proto", """
                syntax = "proto3";
                package pp.order;
                message Order { repeated Item items = 1; map<string, Item> by_customer = 2; }
                message Item { string v = 1; }
                """), "order.proto").findMessageTypeByName("Order");
        final var warnings = new ArrayList<String>();
        final var dropping = new ProtobufMessageMapper(new ProtobufDroppedExtraFields("protobuf_lenient",
                (name, tags) -> { }, () -> 0L, warnings::add));

        for (int size = 1; size <= 3; size++) {
            final var items = new DataList();
            final var byCustomer = new DataMap();
            for (int i = 0; i < size; i++) {
                final var item = new DataStruct();
                item.put("v", new DataString("x"));
                item.put("note", new DataString("extra"));
                items.add(item);
                byCustomer.put("cust-" + i, item);
            }
            final var struct = new DataStruct();
            struct.put("items", items);
            struct.put("by_customer", byCustomer);
            final var message = dropping.toMessage(struct, order);
            assertThat(message.getRepeatedFieldCount(order.findFieldByName("items"))).isEqualTo(size);
            // An error keeps the full path
            assertThatThrownBy(() -> mapper.toMessage(struct, order)).isInstanceOf(ProtobufWriteException.class)
                    .hasMessage(ERROR + "Protobuf message pp.order.Order, field 'items[0]': message pp.order.Item has no fields [note]");
        }

        assertThat(warnings).containsExactly("Notation protobuf_lenient dropped the fields [items[].note, by_customer[].note], "
                + "because Protobuf message pp.order.Order does not have them (extraFields: drop)");
    }

    @Test
    void dropsANoneFieldThatTheMessageDoesNotHaveWithoutReportingIt() {
        final var warnings = new ArrayList<String>();
        final var counted = new ArrayList<Map<String, String>>();
        final var dropping = new ProtobufMessageMapper(new ProtobufDroppedExtraFields("protobuf_lenient",
                (name, tags) -> counted.add(tags), () -> 0L, warnings::add));
        final var struct = new DataStruct();
        struct.put("name", new DataString("n"));
        struct.put("other", DataNull.INSTANCE);

        final var message = dropping.toMessage(struct, MSG);

        assertThat(message.getField(MSG.findFieldByName("name"))).isEqualTo("n");
        assertThat(warnings).isEmpty();
        assertThat(counted).isEmpty();
        final var none = new DataStruct();
        none.put("other", DataNull.INSTANCE);
        assertThatThrownBy(() -> mapper.toMessage(none, MSG))
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg has no fields [other]");
    }

    @Test
    void listsTheFieldsOfASchemaThatTheMessageDoesNotHave() {
        final var inner = new StructSchema("x", "InnerAvro", null, List.of(
                new StructSchema.Field("v", DataSchema.STRING_SCHEMA), new StructSchema.Field("w", DataSchema.STRING_SCHEMA)));
        final var optionalInner = new UnionSchema(new UnionSchema.Member(DataSchema.NULL_SCHEMA), new UnionSchema.Member(inner));
        final var source = new StructSchema("x", "MsgAvro", null, List.of(
                new StructSchema.Field("name", DataSchema.STRING_SCHEMA),
                new StructSchema.Field("cnt", DataSchema.LONG_SCHEMA),
                new StructSchema.Field("inner", optionalInner),
                new StructSchema.Field("inners", new ListSchema(inner))));

        assertThat(ProtobufMessageMapper.extraFields(source, MSG)).containsExactly("cnt", "inner.w", "inners[].w");
        assertThat(ProtobufMessageMapper.extraFields(new ProtobufDescriptorSchemaMapper().toDataSchema(MSG), MSG)).isEmpty();
    }

    @Test
    void namesTheMembersWhenAFieldHasTheNameOfAOneof() {
        final var struct = new DataStruct();
        struct.put("contact", new DataString("a@b.c"));

        assertThatThrownBy(() -> mapper.toMessage(struct, MSG))
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg has no fields [contact]. 'contact' is a oneof: set one of its members [email, pager]");
    }

    @Test
    void failsOnNumbersOutOfRange() {
        assertWriteFails("u32", new DataLong(4294967296L), "field 'u32': value 4294967296 out of range [0, 4294967295]");
        assertWriteFails("u32", new DataInteger(-1), "field 'u32': value -1 out of range [0, 4294967295]");
        assertWriteFails("count", new DataLong(1L << 31), "field 'count': value 2147483648 out of range [-2147483648, 2147483647]");

        final var big = new DataStruct();
        big.put("u32", new DataLong(4294967295L));
        assertThat(mapper.toMessage(big, MSG).getField(MSG.findFieldByName("u32"))).isEqualTo(-1);
    }

    @Test
    void failsWhenTwoMembersOfAOneofAreSet() {
        final var struct = new DataStruct();
        struct.put("email", new DataString("a@b"));
        struct.put("pager", new DataLong(1L));

        assertThatThrownBy(() -> mapper.toMessage(struct, MSG))
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg, field 'contact': more than one member of the oneof is set: [email, pager]");

        struct.put("pager", DataNull.INSTANCE);
        assertThat(mapper.toMessage(struct, MSG).getField(MSG.findFieldByName("email"))).isEqualTo("a@b");
    }

    @Test
    void writesMapEntriesSortedByKey() {
        final var byU32 = map("4294967295", new DataString("max"));
        byU32.put("10", new DataString("ten"));
        byU32.put("2", new DataString("two"));
        final var struct = new DataStruct();
        struct.put("by_u32", byU32);

        final var message = mapper.toMessage(struct, MSG);

        final var field = MSG.findFieldByName("by_u32");
        final var keyField = field.getMessageType().findFieldByName("key");
        final var keys = new ArrayList<Object>();
        for (int i = 0; i < message.getRepeatedFieldCount(field); i++) {
            keys.add(((DynamicMessage) message.getRepeatedField(field, i)).getField(keyField));
        }
        assertThat(keys).containsExactly(2, 10, -1);
    }

    @Test
    void failsOnAMapKeyOfTheWrongType() {
        assertWriteFails("by_u32", map("x", new DataString("one")), "field 'by_u32[x]': the key is not a valid uint32");
    }

    @Test
    void failsOnMessagesNestedTooDeep() {
        final var deep = node(100);
        assertThat(mapper.toMessage(deep, NODE)).isNotNull();

        final var tooDeep = node(101);
        assertThatThrownBy(() -> mapper.toMessage(tooDeep, NODE))
                .isInstanceOf(ProtobufWriteException.class)
                .hasMessageStartingWith(ERROR + "Protobuf message pp.mapper.Node, field 'parent.parent.")
                .hasMessageEndingWith("': the message is nested deeper than 100 levels");
    }

    @Test
    void failsOnNoneInAList() {
        final var inners = new DataList();
        inners.add(new DataStruct());
        inners.add(DataNull.INSTANCE);

        assertWriteFails("inners", inners, "field 'inners[1]': a list can not hold None");
    }

    @Test
    void writesBytesFromAListOfNumbers() {
        final var data = new DataList();
        data.add(new DataInteger(1));
        data.add(new DataInteger(255));
        final var struct = new DataStruct();
        struct.put("data", data);

        assertThat(mapper.toMessage(struct, MSG).getField(MSG.findFieldByName("data"))).isEqualTo(ByteString.copyFrom(new byte[]{1, (byte) 255}));

        data.add(new DataInteger(256));
        assertWriteFails("data", data, "field 'data[2]': value 256 out of range [0, 255]");
    }

    @Test
    void writesUnknownNumbersOnlyToOpenEnums() {
        final var struct = new DataStruct();
        struct.put("color", new DataInteger(7));
        final var message = mapper.toMessage(struct, MSG);
        assertThat(((EnumValueDescriptor) message.getField(MSG.findFieldByName("color"))).getNumber()).isEqualTo(7);

        assertWriteFails("color", new DataString("BLUE"), "field 'color': 'BLUE' is not a value of enum pp.mapper.Color");

        final var closed = ProtoFileParser.parse(Map.of("closed.proto", """
                syntax = "proto2";
                package pp.closed;
                enum Size { SMALL = 1; LARGE = 2; }
                message Shirt { optional Size size = 1; }
                """), "closed.proto").findMessageTypeByName("Shirt");
        final var shirt = new DataStruct();
        shirt.put("size", new DataInteger(7));
        assertThatThrownBy(() -> mapper.toMessage(shirt, closed))
                .hasMessage(ERROR + "Protobuf message pp.closed.Shirt, field 'size': 7 is not a value of enum pp.closed.Size");
    }

    @Test
    void failsOnMissingRequiredFields() {
        final var descriptor = ProtoFileParser.parse(Map.of("req.proto", """
                syntax = "proto2";
                package pp.req;
                message Req { required string id = 1; }
                """), "req.proto").findMessageTypeByName("Req");

        assertThatThrownBy(() -> mapper.toMessage(new DataStruct(), descriptor))
                .hasMessage(ERROR + "Protobuf message pp.req.Req: missing required fields [id]");
    }

    private void assertWriteFails(String field, DataObject value, String expected) {
        final var struct = new DataStruct();
        struct.put(field, value);
        assertThatThrownBy(() -> mapper.toMessage(struct, MSG))
                .isInstanceOf(ProtobufWriteException.class)
                .hasMessage(ERROR + "Protobuf message pp.mapper.Msg, " + expected);
    }

    private static DataMap map(String key, DataObject value) {
        final var result = new DataMap(DataString.DATATYPE);
        result.put(key, value);
        return result;
    }

    private static DataStruct node(int levels) {
        DataStruct result = null;
        for (int i = 0; i < levels; i++) {
            final var node = new DataStruct();
            node.put("name", new DataString("n" + i));
            if (result != null) node.put("parent", result);
            result = node;
        }
        return result;
    }

    private static DynamicMessage entry(Descriptor entryType, Object key, Object value) {
        return DynamicMessage.newBuilder(entryType)
                .setField(entryType.findFieldByName("key"), key)
                .setField(entryType.findFieldByName("value"), value)
                .build();
    }
}
