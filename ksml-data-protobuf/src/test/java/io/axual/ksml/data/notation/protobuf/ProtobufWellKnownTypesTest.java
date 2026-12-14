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
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.axual.ksml.data.object.DataBoolean;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataMap;
import io.axual.ksml.data.object.DataNull;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.DataType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufWellKnownTypesTest {
    private static final Descriptor ALL = ProtoFileParser.parse(Map.of("wkt.proto", """
            syntax = "proto3";
            package pp.wkt;
            import "google/protobuf/wrappers.proto";
            import "google/protobuf/struct.proto";
            import "google/protobuf/timestamp.proto";
            import "google/protobuf/duration.proto";
            message All {
              google.protobuf.DoubleValue d = 1;
              google.protobuf.FloatValue f = 2;
              google.protobuf.Int64Value i64 = 3;
              google.protobuf.UInt64Value u64 = 4;
              google.protobuf.Int32Value i32 = 5;
              google.protobuf.UInt32Value u32 = 6;
              google.protobuf.BoolValue b = 7;
              google.protobuf.StringValue s = 8;
              google.protobuf.BytesValue by = 9;
              google.protobuf.Struct attrs = 10;
              google.protobuf.Value v = 11;
              google.protobuf.ListValue list = 12;
              google.protobuf.Timestamp at = 13;
              google.protobuf.Duration took = 14;
              repeated google.protobuf.Int64Value counts = 15;
              repeated google.protobuf.Value values = 16;
              map<string, google.protobuf.Value> props = 17;
              oneof kind {
                string text = 18;
                google.protobuf.Value any_value = 19;
                google.protobuf.Int32Value w = 20;
              }
              map<string, google.protobuf.Int32Value> wmap = 21;
            }
            """), "wkt.proto").findMessageTypeByName("All");
    private static final String ERROR = "KSML data error: Protobuf message pp.wkt.All, ";

    private final ProtobufDescriptorSchemaMapper schemaMapper = new ProtobufDescriptorSchemaMapper();
    private final ProtobufMessageMapper mapper = new ProtobufMessageMapper();

    @Test
    void readsWrappersAsTheirPlainValue() {
        final var message = DynamicMessage.newBuilder(ALL)
                .setField(ALL.findFieldByName("i64"), wrapper("i64", 5L))
                .setField(ALL.findFieldByName("u32"), wrapper("u32", -1))
                .setField(ALL.findFieldByName("b"), wrapper("b", false))
                .addRepeatedField(ALL.findFieldByName("counts"), wrapper("counts", 7L))
                .build();
        final var struct = read(message);

        assertThat(struct.get("i64")).isEqualTo(new DataLong(5L));
        assertThat(struct.get("u32")).isEqualTo(new DataLong(4294967295L));
        // A wrapper that is set to its default value is still there
        assertThat(struct.get("b")).isEqualTo(new DataBoolean(false));
        assertThat(struct.get("s")).isNull();
        assertThat(((DataList) struct.get("counts")).get(0)).isEqualTo(new DataLong(7L));
    }

    @Test
    void readsStructValueAndListValueAsPlainData() {
        final var data = new DataStruct();
        final var attrs = new DataMap(DataType.UNKNOWN);
        attrs.put("n", new DataInteger(1));
        attrs.put("list", list(new DataBoolean(true), DataNull.INSTANCE, new DataString("x")));
        data.put("attrs", attrs);
        data.put("v", new DataString("text"));
        data.put("list", list(new DataDouble(1.5)));
        final var struct = read(mapper.toMessage(data, ALL));

        final var readAttrs = (DataMap) struct.get("attrs");
        assertThat(readAttrs.get("n")).isEqualTo(new DataDouble(1.0));
        assertThat(readAttrs.get("list")).isEqualTo(list(new DataBoolean(true), DataNull.INSTANCE, new DataString("x")));
        assertThat(struct.get("v")).isEqualTo(new DataString("text"));
        assertThat(struct.get("list")).isEqualTo(list(new DataDouble(1.5)));
    }

    @Test
    void writesWrappersFromAPlainValueOrTheOldDict() {
        final var data = new DataStruct();
        data.put("i64", new DataInteger(0));
        data.put("s", new DataString("hi"));
        data.put("by", new DataBytes(new byte[]{1, 2}));
        final var old = new DataStruct();
        old.put("value", new DataLong(3L));
        data.put("i32", old);
        data.put("d", DataNull.INSTANCE);
        final var message = mapper.toMessage(data, ALL);

        // A zero is written as a wrapper that is set
        assertThat(message.hasField(ALL.findFieldByName("i64"))).isTrue();
        assertThat((long) innerValue(message, "i64")).isZero();
        assertThat(innerValue(message, "s")).isEqualTo("hi");
        assertThat(innerValue(message, "i32")).isEqualTo(3);
        assertThat(message.hasField(ALL.findFieldByName("d"))).isFalse();
    }

    @Test
    void failsOnAWrapperValueOfTheWrongType() {
        assertWriteFails("i32", new DataString("5"), "field 'i32': can not write string to a field of type int32");
        assertWriteFails("i32", new DataLong(1L << 40), "field 'i32': value 1099511627776 out of range [-2147483648, 2147483647]");
        assertWriteFails("b", new DataString("true"), "field 'b': can not write string to a field of type bool");
    }

    @Test
    void writesNoneToAValueFieldAsNullAndLeavesOutAMissingKey() {
        final var data = new DataStruct();
        data.put("v", DataNull.INSTANCE);
        data.put("values", list(DataNull.INSTANCE, new DataInteger(2)));
        final var message = mapper.toMessage(data, ALL);

        assertThat(message.hasField(ALL.findFieldByName("v"))).isTrue();
        final var struct = read(message);
        assertThat(struct.get("v")).isEqualTo(DataNull.INSTANCE);
        assertThat(struct.get("values")).isEqualTo(list(DataNull.INSTANCE, new DataDouble(2.0)));
        assertThat(read(mapper.toMessage(new DataStruct(), ALL)).get("v")).isNull();
    }

    @Test
    void keepsStructKeysThatStartWithAnAt() {
        final var attrs = new DataMap(DataType.UNKNOWN);
        attrs.put("@timestamp", new DataString("2026-01-01"));
        attrs.put("msg", new DataString("hi"));
        final var data = new DataStruct();
        data.put("attrs", attrs);

        final var again = read(mapper.toMessage(read(mapper.toMessage(data, ALL)), ALL));
        assertThat(((DataMap) again.get("attrs")).get("@timestamp")).isEqualTo(new DataString("2026-01-01"));
    }

    @Test
    void writesNoneInAMapOfValuesBack() {
        final var props = new DataMap(DataType.UNKNOWN);
        props.put("a", new DataInteger(1));
        props.put("b", DataNull.INSTANCE);
        final var data = new DataStruct();
        data.put("props", props);

        final var again = read(mapper.toMessage(read(mapper.toMessage(data, ALL)), ALL));
        assertThat(((DataMap) again.get("props")).get("b")).isEqualTo(DataNull.INSTANCE);
        assertThat(((DataMap) again.get("props")).get("a")).isEqualTo(new DataDouble(1.0));
    }

    @Test
    void writesNoneForAValueInAOneofOnlyWhenNoOtherMemberIsSet() {
        final var both = new DataStruct();
        both.put("text", new DataString("keep"));
        both.put("any_value", DataNull.INSTANCE);
        final var kept = read(mapper.toMessage(both, ALL));
        assertThat(kept.get("text")).isEqualTo(new DataString("keep"));
        assertThat(kept.get("any_value")).isNull();

        final var alone = new DataStruct();
        alone.put("any_value", DataNull.INSTANCE);
        assertThat(read(mapper.toMessage(alone, ALL)).get("any_value")).isEqualTo(DataNull.INSTANCE);
    }

    @Test
    void leavesOutAWrapperInTheOldDictFormWithoutAValue() {
        final var noValue = new DataStruct();
        noValue.put("value", DataNull.INSTANCE);
        final var data = new DataStruct();
        data.put("i64", noValue);
        data.put("i32", new DataStruct());
        final var message = mapper.toMessage(data, ALL);

        assertThat(message.hasField(ALL.findFieldByName("i64"))).isFalse();
        assertThat(message.hasField(ALL.findFieldByName("i32"))).isFalse();
    }

    @Test
    void treatsAWrapperInTheOldDictFormWithoutAValueAsNoneInListsMapsAndOneofs() {
        final var noValue = new DataStruct();
        noValue.put("value", DataNull.INSTANCE);
        assertWriteFails("counts", list(new DataLong(1L), noValue), "field 'counts[1]': a list can not hold None");
        assertWriteFails("counts", list(new DataStruct()), "field 'counts[0]': a list can not hold None");
        final var map = new DataMap(DataType.UNKNOWN);
        map.put("a", new DataStruct());
        assertWriteFails("wmap", map, "field 'wmap[a]': a map can not hold None as a value");

        final var data = new DataStruct();
        data.put("text", new DataString("x"));
        data.put("w", noValue);
        final var struct = read(mapper.toMessage(data, ALL));
        assertThat(struct.get("text")).isEqualTo(new DataString("x"));
        assertThat(struct.get("w")).isNull();
    }

    @Test
    void doesNotListTheFieldsOfARecordThatGoesIntoAStruct() {
        final var attrs = new StructSchema("x", "AttrsAvro", null, List.of(new StructSchema.Field("color", DataSchema.STRING_SCHEMA)));
        final var source = new StructSchema("x", "AllAvro", null, List.of(new StructSchema.Field("attrs", attrs)));

        assertThat(ProtobufMessageMapper.extraFields(source, ALL)).isEmpty();
    }

    @Test
    void failsOnAnIntegerThatADoubleCanNotHoldExactly() {
        final var attrs = new DataMap(DataType.UNKNOWN);
        attrs.put("big", new DataLong((1L << 53) + 1));
        assertWriteFails("attrs", attrs, "field 'attrs[big]': the number 9007199254740993 does not fit a google.protobuf.Value exactly, because it holds numbers as doubles");
        assertWriteFails("v", new DataBytes(new byte[]{1}), "field 'v': can not write bytes to google.protobuf.Value");
        assertWriteFails("attrs", new DataString("x"), "field 'attrs': can not write string as google.protobuf.Struct, it needs a dict");
        assertWriteFails("list", new DataString("x"), "field 'list': can not write string as google.protobuf.ListValue, it needs a list");
    }

    @Test
    void writesTimestampAndDurationFromText() {
        final var data = new DataStruct();
        data.put("at", new DataString("2026-11-28T10:00:00.123456789Z"));
        data.put("took", new DataString("-1.5s"));
        final var struct = read(mapper.toMessage(data, ALL));

        final var at = (DataStruct) struct.get("at");
        assertThat(at.get("seconds")).isEqualTo(new DataLong(1795860000L));
        assertThat(at.get("nanos")).isEqualTo(new DataInteger(123456789));
        final var took = (DataStruct) struct.get("took");
        assertThat(took.get("seconds")).isEqualTo(new DataLong(-1L));
        assertThat(took.get("nanos")).isEqualTo(new DataInteger(-500000000));

        // An offset is turned into UTC
        final var withOffset = new DataStruct();
        withOffset.put("at", new DataString("2026-11-28t11:00:00+01:00"));
        assertThat(((DataStruct) read(mapper.toMessage(withOffset, ALL)).get("at")).get("seconds")).isEqualTo(new DataLong(1795860000L));
    }

    @Test
    void failsOnTextThatIsNotATimestampOrDuration() {
        assertWriteFails("at", new DataString("yesterday"), "field 'at': 'yesterday' is not a valid google.protobuf.Timestamp, write it like 2026-11-28T10:00:00Z");
        assertWriteFails("at", new DataString("2026-01-01T00:00Z"), "field 'at': '2026-01-01T00:00Z' is not a valid google.protobuf.Timestamp, write it like 2026-11-28T10:00:00Z");
        assertWriteFails("at", new DataString("2026-02-30T00:00:00Z"), "field 'at': '2026-02-30T00:00:00Z' is not a valid google.protobuf.Timestamp, write it like 2026-11-28T10:00:00Z");
        assertWriteFails("at", new DataString("2026-01-01T24:00:00Z"), "field 'at': '2026-01-01T24:00:00Z' is not a valid google.protobuf.Timestamp, write it like 2026-11-28T10:00:00Z");
        assertWriteFails("took", new DataString("90"), "field 'took': '90' is not a valid google.protobuf.Duration, write it like 1.5s");
        assertWriteFails("took", new DataString("315576000001s"), "field 'took': '315576000001s' is out of range of a google.protobuf.Duration");
    }

    private DataStruct read(Message message) {
        return mapper.toDataObject(message, schemaMapper.toDataSchema(ALL));
    }

    private void assertWriteFails(String field, DataObject value, String expected) {
        final var struct = new DataStruct();
        struct.put(field, value);
        assertThatThrownBy(() -> mapper.toMessage(struct, ALL))
                .isInstanceOf(ProtobufWriteException.class)
                .hasMessage(ERROR + expected);
    }

    private static DynamicMessage wrapper(String field, Object value) {
        final var type = ALL.findFieldByName(field).getMessageType();
        return DynamicMessage.newBuilder(type).setField(type.findFieldByName("value"), value).build();
    }

    private static Object innerValue(Message message, String field) {
        final var wrapper = (Message) message.getField(ALL.findFieldByName(field));
        return wrapper.getField(wrapper.getDescriptorForType().findFieldByName("value"));
    }

    private static DataList list(DataObject... values) {
        final var result = new DataList(DataType.UNKNOWN);
        for (final var value : values) result.add(value);
        return result;
    }
}
