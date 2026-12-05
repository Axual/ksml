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
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataEnum;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataMap;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import org.junit.jupiter.api.Test;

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
    void readsUnsignedNumbersAsLongs() {
        final var message = DynamicMessage.newBuilder(MSG)
                .setField(MSG.findFieldByName("u32"), -1)
                .setField(MSG.findFieldByName("u64"), -1L)
                .addRepeatedField(MSG.findFieldByName("by_u32"), entry(MSG.findFieldByName("by_u32").getMessageType(), -1, "max"))
                .build();
        final var struct = mapper.toDataObject(message, schemaMapper.toDataSchema(MSG));

        assertThat(struct.get("u32")).isEqualTo(new DataLong(4294967295L));
        assertThat(struct.get("u64")).isEqualTo(new DataLong(-1L));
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
    void writesAPlainStructByFieldName() {
        final var struct = new DataStruct();
        struct.put("name", new DataString("n"));
        struct.put("u32", new DataInteger(5));
        struct.put("color", new DataString("RED"));
        struct.put("unknown", new DataString("ignored"));

        final var message = mapper.toMessage(struct, MSG);

        assertThat(message.getField(MSG.findFieldByName("name"))).isEqualTo("n");
        assertThat(message.getField(MSG.findFieldByName("u32"))).isEqualTo(5);
        assertThat(((EnumValueDescriptor) message.getField(MSG.findFieldByName("color"))).getName()).isEqualTo("RED");
    }

    @Test
    void failsToWriteAValueOfTheWrongType() {
        final var struct = new DataStruct();
        struct.put("name", new DataInteger(1));

        assertThatThrownBy(() -> mapper.toMessage(struct, MSG))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("pp.mapper.Msg.name");
    }

    private static DynamicMessage entry(Descriptor entryType, Object key, Object value) {
        return DynamicMessage.newBuilder(entryType)
                .setField(entryType.findFieldByName("key"), key)
                .setField(entryType.findFieldByName("value"), value)
                .build();
    }
}
