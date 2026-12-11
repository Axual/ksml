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
import com.google.protobuf.UnknownFieldSet;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.data.util.HiddenKeys;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class ProtobufLostUnknownFieldsTest {
    private static final Descriptor ORDER = ProtoFileParser.parse(Map.of("lost.proto", """
            syntax = "proto3";
            package pp.lost;
            message Order { string id = 1; }
            message Other { string id = 1; }
            """), "lost.proto").findMessageTypeByName("Order");
    private static final Descriptor OTHER = ORDER.getFile().findMessageTypeByName("Other");

    private final ProtobufDescriptorSchemaMapper schemaMapper = new ProtobufDescriptorSchemaMapper();
    private final ProtobufMessageMapper mapper = new ProtobufMessageMapper();
    private final AtomicLong clock = new AtomicLong();
    private final List<String> warnings = new ArrayList<>();
    private final List<Map<String, String>> counted = new ArrayList<>();
    private final ProtobufLostUnknownFields lost = new ProtobufLostUnknownFields("protobuf",
            (name, tags) -> counted.add(tags), clock::get, warnings::add);

    @Test
    void warnsOnceWhenANewDictLosesTheUnknownFields() {
        lost.check("enrich_order", type(ORDER), plain(), read(ORDER, 3, 7));

        assertThat(warnings).containsExactly("Python function enrich_order returned pp.lost.Order without the unknown fields [3, 7] of its input; "
                + "they are not written. Change the dict that the function got to keep them");
        assertThat(counted).containsExactly(Map.of("target", "pp.lost.Order", "notation", "protobuf", "reason", "unknown-fields"));
    }

    @Test
    void staysQuietWhenTheDictKeepsTheUnknownFields() {
        final var input = read(ORDER, 3);
        final var result = new DataStruct();
        input.entrySet().forEach(e -> result.put(e.getKey(), e.getValue()));
        result.put("id", new DataString("changed"));

        lost.check("enrich_order", type(ORDER), result, input);

        assertThat(warnings).isEmpty();
        assertThat(counted).isEmpty();
    }

    @Test
    void staysQuietForAnotherTargetMessage() {
        lost.check("to_other", type(OTHER), plain(), read(ORDER, 3));

        assertThat(warnings).isEmpty();
    }

    @Test
    void staysQuietWithoutUnknownFields() {
        final var input = read(ORDER);

        assertThat(input.get(HiddenKeys.UNKNOWN)).isNull();
        lost.check("enrich_order", type(ORDER), plain(), input);

        assertThat(warnings).isEmpty();
    }

    @Test
    void logsAtMostOnceAMinuteWithTheCount() {
        final var input = read(ORDER, 3);
        for (int i = 0; i < 4; i++) lost.check("enrich_order", type(ORDER), plain(), input);
        clock.addAndGet(ProtobufLostUnknownFields.LOG_INTERVAL);
        lost.check("enrich_order", type(ORDER), plain(), input);

        assertThat(warnings).hasSize(2);
        assertThat(warnings.get(1)).isEqualTo("Python function enrich_order returned pp.lost.Order without the unknown fields [3] of its input, "
                + "4 times since the last line; they are not written");
        assertThat(counted).hasSize(5);
    }

    @Test
    void warnsWhenAJoinReturnsTheOtherSide() {
        final var left = read(ORDER, 3);
        final var right = read(ORDER);

        lost.check("join_orders", type(ORDER), right, left, right);

        assertThat(warnings).singleElement().asString().contains("without the unknown fields [3]");
    }

    @Test
    void staysQuietWhenAReducerReturnsOneOfItsInputs() {
        final var first = readWithValue(ORDER, 1, 3);
        final var second = readWithValue(ORDER, 2, 3);
        assertThat(first.get(HiddenKeys.UNKNOWN)).isNotEqualTo(second.get(HiddenKeys.UNKNOWN));

        lost.check("keep_first", type(ORDER), first, first, second);
        lost.check("keep_latest", type(ORDER), second, first, second);

        assertThat(warnings).isEmpty();
    }

    @Test
    void findsMessagesInListsAndTuples() {
        final var list = new DataList();
        list.add(read(ORDER, 5));
        final var result = plain();
        result.put(HiddenKeys.DESCRIPTOR, read(ORDER).get(HiddenKeys.DESCRIPTOR));

        lost.check("split", null, new DataTuple(new DataString("k"), result), list);

        assertThat(warnings).singleElement().asString().contains("returned pp.lost.Order without the unknown fields [5]");
    }

    private DataStruct read(Descriptor descriptor, int... unknownNumbers) {
        return readWithValue(descriptor, 1, unknownNumbers);
    }

    private DataStruct readWithValue(Descriptor descriptor, long unknownValue, int... unknownNumbers) {
        final var unknown = UnknownFieldSet.newBuilder();
        for (final var number : unknownNumbers) {
            unknown.mergeField(number, UnknownFieldSet.Field.newBuilder().addVarint(unknownValue).build());
        }
        final var message = DynamicMessage.newBuilder(descriptor)
                .setField(descriptor.findFieldByName("id"), "o1")
                .setUnknownFields(unknown.build())
                .build();
        return mapper.toDataObject(message, schemaMapper.toDataSchema(descriptor));
    }

    private StructType type(Descriptor descriptor) {
        return new StructType(schemaMapper.toDataSchema(descriptor));
    }

    private static DataStruct plain() {
        final var struct = new DataStruct();
        struct.put("id", new DataString("o1"));
        return struct;
    }
}
