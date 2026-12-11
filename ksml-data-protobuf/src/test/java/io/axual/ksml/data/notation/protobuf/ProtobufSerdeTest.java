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
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.exception.SchemaRegistryUnreachableException;
import io.axual.ksml.data.notation.InternalTopicNames;
import io.axual.ksml.data.notation.NotationMetrics;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.util.HiddenKeys;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufSerdeTest {
    private static final String PROTO = """
            syntax = "proto3";
            package pp.serde;
            message Sensor { string id = 1; int64 value = 2; }
            """;
    private static final Descriptor SENSOR = ProtoFileParser.parse(Map.of("serde.proto", PROTO), "serde.proto").findMessageTypeByName("Sensor");
    private static final ProtobufStructSchema SCHEMA = new ProtobufDescriptorSchemaMapper().toDataSchema(SENSOR);
    // A newer version of the same file, with one more field
    private static final Descriptor SENSOR_V2 = ProtoFileParser.parse(Map.of("serde.proto", PROTO.replace("int64 value = 2;", "int64 value = 2; string unit = 3;")), "serde.proto")
            .findMessageTypeByName("Sensor");

    private final List<Map<String, String>> counted = new ArrayList<>();
    private final NotationMetrics metrics = (name, tags) -> {
        assertThat(name).isEqualTo(ProtobufSerde.ERRORS_METRIC);
        counted.add(tags);
    };
    private final CapturingSerializer registrySerializer = new CapturingSerializer();
    private final InternalTopicNames internalTopics = new InternalTopicNames();

    // Reads a test layout: the magic byte 00, then the message name as one length byte and ASCII, then the message
    private static final ProtobufHeaderReader TEST_READER = (data, headers) -> {
        final var cursor = new ProtobufHeaderCursor("Test", "record value", data);
        if (cursor.readUnsignedByte("the magic byte") != 0) throw cursor.error("no magic byte");
        final var name = new String(cursor.readBytes(cursor.readUnsignedByte("the name length"), "the name"));
        return new ProtobufRecordHeader(1L, null, name, null, cursor.position(), cursor.remaining());
    };

    private ProtobufSerde serde(boolean isKey) {
        return serde(SCHEMA, isKey);
    }

    private ProtobufSerde serde(ProtobufStructSchema schema, boolean isKey) {
        return new ProtobufSerde("my_protobuf", registrySerializer, TEST_READER, new ProtobufMessageMapper(), schema, metrics, internalTopics, isKey);
    }

    private static byte[] recordBytes(String name, byte[] message) {
        final var result = new byte[2 + name.length() + message.length];
        result[1] = (byte) name.length();
        System.arraycopy(name.getBytes(), 0, result, 2, name.length());
        System.arraycopy(message, 0, result, 2 + name.length(), message.length);
        return result;
    }

    private static byte[] sensor(String id, long value) {
        return DynamicMessage.newBuilder(SENSOR)
                .setField(SENSOR.findFieldByName("id"), id)
                .setField(SENSOR.findFieldByName("value"), value)
                .build().toByteArray();
    }

    @Test
    void readsARecordWithTheDescriptorOfTheStream() {
        final var result = (DataStruct) serde(false).deserializer().deserialize("sensors", recordBytes("Sensor", sensor("s1", 7)));

        assertThat(result.type().schema()).isSameAs(SCHEMA);
        assertThat(result.get("id")).isEqualTo(new DataString("s1"));
        assertThat(result.get("value")).isEqualTo(new DataLong(7L));
        assertThat(counted).isEmpty();
    }

    @Test
    void readsARecordOfANewerVersionWithTheOlderDescriptor() {
        final var newer = DynamicMessage.newBuilder(SENSOR_V2)
                .setField(SENSOR_V2.findFieldByName("id"), "s1")
                .setField(SENSOR_V2.findFieldByName("value"), 7L)
                .setField(SENSOR_V2.findFieldByName("unit"), "C")
                .build().toByteArray();

        final var result = (DataStruct) serde(false).deserializer().deserialize("sensors", recordBytes("Sensor", newer));

        assertThat(result.get("id")).isEqualTo(new DataString("s1"));
        assertThat(result.get("value")).isEqualTo(new DataLong(7L));
        assertThat(result.get("unit")).as("KSML drops a field that the descriptor of the stream does not know").isNull();
        assertThat(counted).isEmpty();
    }

    @Test
    void readsARecordOfAnOlderVersionWithTheNewerDescriptor() {
        final var newerSchema = new ProtobufDescriptorSchemaMapper().toDataSchema(SENSOR_V2);

        final var result = (DataStruct) serde(newerSchema, false).deserializer().deserialize("sensors", recordBytes("Sensor", sensor("s1", 7)));

        assertThat(result.get("id")).isEqualTo(new DataString("s1"));
        assertThat(result.get("value")).isEqualTo(new DataLong(7L));
        assertThat(result.get("unit")).as("The new field has its default value").isEqualTo(new DataString(""));
        assertThat(counted).isEmpty();
    }

    @Test
    void readsKeysWithTheSameRules() {
        final var serde = serde(true);
        final var result = (DataStruct) serde.deserializer().deserialize("sensors", recordBytes("Sensor", sensor("k", 1)));
        assertThat(result.get("id")).isEqualTo(new DataString("k"));

        assertThatThrownBy(() -> serde.deserializer().deserialize("sensors", new byte[]{1}))
                .hasMessageContaining("the key of a record on topic sensors");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "read", "reason", "header"));
    }

    @Test
    void readsNullAsNull() {
        assertThat(serde(false).deserializer().deserialize("sensors", null)).isNull();
    }

    @Test
    void countsARecordWithoutTheMagicByteAsHeaderError() {
        final var deserializer = serde(false).deserializer();
        final var data = sensor("s1", 7);

        assertThatThrownBy(() -> deserializer.deserialize("sensors", data))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessage("KSML data error: Notation my_protobuf can not read the value of a record on topic sensors: "
                        + "Test Protobuf record value (6 bytes): no magic byte");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "read", "reason", "header"));
    }

    @Test
    void countsAnotherMessageNameAsHeaderErrorAndNamesBothNames() {
        final var deserializer = serde(false).deserializer();
        final var data = recordBytes("Order", sensor("s1", 7));

        assertThatThrownBy(() -> deserializer.deserialize("sensors", data))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("Order")
                .hasMessageContaining("Sensor (pp.serde.Sensor)");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "read", "reason", "header"));
    }

    @Test
    void countsBytesThatDoNotParseAsParseError() {
        final var deserializer = serde(false).deserializer();
        // Field 1 as a string of length 5 with only 1 byte
        final var data = recordBytes("Sensor", new byte[]{0x0a, 0x05, 0x41});

        assertThatThrownBy(() -> deserializer.deserialize("sensors", data))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("does not parse as pp.serde.Sensor");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "read", "reason", "parse"));
    }

    @Test
    void writesAMessageOfTheDescriptorWithTheRegistrySerializer() {
        final var struct = new DataStruct(SCHEMA);
        struct.put("id", new DataString("s1"));
        struct.put("value", new DataLong(7L));

        serde(false).serializer().serialize("sensors", struct);

        final var message = (DynamicMessage) registrySerializer.last;
        assertThat(message.getDescriptorForType()).isSameAs(SENSOR);
        assertThat(message.getField(SENSOR.findFieldByName("id"))).isEqualTo("s1");
        assertThat(message.getField(SENSOR.findFieldByName("value"))).isEqualTo(7L);
    }

    @Test
    void writesNullForANullStruct() {
        serde(false).serializer().serialize("sensors", new DataStruct(SCHEMA, true));
        assertThat(registrySerializer.last).isNull();
        assertThat(registrySerializer.calls).isEqualTo(1);
    }

    @Test
    void countsAValueThatDoesNotFitAsWriteError() {
        final var serializer = serde(false).serializer();
        final var struct = new DataStruct();
        struct.put("value", new DataString("seven"));

        assertThatThrownBy(() -> serializer.serialize("sensors", struct))
                .isInstanceOf(DataException.class)
                .hasMessage("KSML data error: Notation my_protobuf can not write the value of a record to topic sensors: "
                        + "Protobuf message pp.serde.Sensor, field 'value': can not write string to a field of type int64");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "write", "reason", "value"));
        assertThat(registrySerializer.calls).isZero();
    }

    @Test
    void countsAnExtraFieldAsWriteError() {
        final var serializer = serde(true).serializer();
        final var struct = new DataStruct();
        struct.put("idd", new DataString("typo"));

        assertThatThrownBy(() -> serializer.serialize("sensors", struct))
                .hasMessageContaining("can not write the key of a record to topic sensors: Protobuf message pp.serde.Sensor has no fields [idd]");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "write", "reason", "extra-field"));
    }

    private static DataStruct sensorStruct(String id, long value) {
        final var struct = new DataStruct(SCHEMA);
        struct.put("id", new DataString(id));
        struct.put("value", new DataLong(value));
        return struct;
    }

    @Test
    void writesAValueOnAnInternalTopicWithTheMarkerAndTheDescriptorIdAndNoRegistry() {
        internalTopics.set(Set.of("app-step-repartition"));
        final var serde = serde(false);

        final var bytes = serde.serializer().serialize("app-step-repartition", sensorStruct("s1", 7));

        assertThat(registrySerializer.calls).isZero();
        assertThat(bytes[0]).isEqualTo((byte) 0x02);
        assertThat(ByteBuffer.wrap(bytes, 1, 8).getLong()).isEqualTo(ProtobufDescriptorIds.keep(SENSOR));
        assertThat(Arrays.copyOfRange(bytes, 9, bytes.length)).isEqualTo(sensor("s1", 7));

        final var result = (DataStruct) serde.deserializer().deserialize("app-step-repartition", bytes);
        assertThat(result.get("id")).isEqualTo(new DataString("s1"));
        assertThat(result.get("value")).isEqualTo(new DataLong(7L));
    }

    @Test
    void writesAKeyOnAnInternalTopicWithTheMarkerOnly() {
        internalTopics.set(Set.of("app-store-changelog"));
        final var serde = serde(true);

        final var bytes = serde.serializer().serialize("app-store-changelog", sensorStruct("k", 1));

        assertThat(registrySerializer.calls).isZero();
        assertThat(bytes[0]).isEqualTo((byte) 0x02);
        assertThat(Arrays.copyOfRange(bytes, 1, bytes.length)).isEqualTo(sensor("k", 1));
        assertThat(((DataStruct) serde.deserializer().deserialize("app-store-changelog", bytes)).get("id")).isEqualTo(new DataString("k"));
    }

    @Test
    void dropsUnknownFieldsWhenItReadsAKeyAlsoInANestedMessage() {
        final var proto = """
                syntax = "proto3";
                package pp.serde;
                message Inner { string name = 1; }
                message Outer { string id = 1; Inner inner = 2; }
                """;
        final var outer = ProtoFileParser.parse(Map.of("nested.proto", proto), "nested.proto").findMessageTypeByName("Outer");
        final var newer = ProtoFileParser.parse(Map.of("nested.proto", proto
                .replace("string name = 1;", "string name = 1; string extra = 2;")
                .replace("Inner inner = 2;", "Inner inner = 2; string region = 3;")), "nested.proto").findMessageTypeByName("Outer");
        final var inner = newer.findFieldByName("inner").getMessageType();
        final var bytes = recordBytes("Outer", DynamicMessage.newBuilder(newer)
                .setField(newer.findFieldByName("id"), "k")
                .setField(newer.findFieldByName("region"), "eu")
                .setField(newer.findFieldByName("inner"), DynamicMessage.newBuilder(inner)
                        .setField(inner.findFieldByName("name"), "n")
                        .setField(inner.findFieldByName("extra"), "x")
                        .build())
                .build().toByteArray());
        final var schema = new ProtobufDescriptorSchemaMapper().toDataSchema(outer);

        final var key = (DataStruct) serde(schema, true).deserializer().deserialize("sensors", bytes);
        assertThat(key.get(HiddenKeys.UNKNOWN)).isNull();
        assertThat(((DataStruct) key.get("inner")).get(HiddenKeys.UNKNOWN)).isNull();
        assertThat(((DataStruct) key.get("inner")).get("name")).isEqualTo(new DataString("n"));

        final var value = (DataStruct) serde(schema, false).deserializer().deserialize("sensors", bytes);
        assertThat(value.get(HiddenKeys.UNKNOWN)).isNotNull();
        assertThat(((DataStruct) value.get("inner")).get(HiddenKeys.UNKNOWN)).isNotNull();
    }

    @Test
    void dropsUnknownFieldsFromAKeyThatIsMadeFromAValueOnAnInternalTopicOnly() {
        internalTopics.set(Set.of("app-store-changelog"));
        final var newer = DynamicMessage.newBuilder(SENSOR_V2)
                .setField(SENSOR_V2.findFieldByName("id"), "k")
                .setField(SENSOR_V2.findFieldByName("value"), 1L)
                .setField(SENSOR_V2.findFieldByName("unit"), "C")
                .build().toByteArray();
        final var value = serde(false).deserializer().deserialize("sensors", recordBytes("Sensor", newer));
        final var key = serde(true);

        final var internalKey = key.serializer().serialize("app-store-changelog", value);
        assertThat(Arrays.copyOfRange(internalKey, 1, internalKey.length)).isEqualTo(sensor("k", 1));

        key.serializer().serialize("sensors", value);
        assertThat(((Message) registrySerializer.last).getUnknownFields().asMap()).containsKey(3);

        final var internalValue = serde(false).serializer().serialize("app-store-changelog", value);
        assertThat(internalValue).hasSizeGreaterThan(9 + sensor("k", 1).length);
    }

    @Test
    void usesTheRegistryForATopicThatIsNotOnTheList() {
        internalTopics.set(Set.of("app-step-repartition"));

        serde(false).serializer().serialize("sensors", sensorStruct("s1", 7));

        assertThat(registrySerializer.calls).isEqualTo(1);
    }

    @Test
    void readsEveryMarkerFromTwoToSevenOnAnInternalTopic() {
        internalTopics.set(Set.of("app-step-repartition"));
        final var deserializer = serde(true).deserializer();
        for (int marker = 2; marker <= 7; marker++) {
            final var message = sensor("m" + marker, marker);
            final var data = new byte[message.length + 1];
            data[0] = (byte) marker;
            System.arraycopy(message, 0, data, 1, message.length);
            assertThat(((DataStruct) deserializer.deserialize("app-step-repartition", data)).get("id")).isEqualTo(new DataString("m" + marker));
        }
    }

    @Test
    void failsARecordOnAnInternalTopicWithAnotherFirstByte() {
        internalTopics.set(Set.of("app-step-repartition"));
        final var deserializer = serde(false).deserializer();
        final var data = recordBytes("Sensor", sensor("s1", 7));

        assertThatThrownBy(() -> deserializer.deserialize("app-step-repartition", data))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("can not read the value of a record on topic app-step-repartition")
                .hasMessageContaining("the first byte is 00, but KSML writes a marker byte from 02 to 07");
        assertThat(counted).containsExactly(Map.of("topic", "app-step-repartition", "direction", "read", "reason", "header"));
    }

    @Test
    void writesNullForANullStructOnAnInternalTopic() {
        internalTopics.set(Set.of("app-store-changelog"));
        assertThat(serde(false).serializer().serialize("app-store-changelog", new DataStruct(SCHEMA, true))).isNull();
        assertThat(registrySerializer.calls).isZero();
    }

    @Test
    void countsAFailureOfTheRegistrySerializerOnceAsRegistryErrorAndKeepsTheException() {
        final var failure = new SerializationException("Error registering Protobuf schema");
        final Serializer<Object> failing = (topic, data) -> {
            throw failure;
        };
        final var serializer = new ProtobufSerde("my_protobuf", failing, TEST_READER, new ProtobufMessageMapper(), SCHEMA, metrics, internalTopics, false).serializer();
        final var struct = sensorStruct("s1", 7);

        assertThatThrownBy(() -> serializer.serialize("sensors", struct)).isSameAs(failure);
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "write", "reason", "registry"));
    }

    @Test
    void countsARegistryErrorAlsoWhenTheRecordHasHeaders() {
        final var serializer = new ProtobufSerde("my_protobuf", new FailingWithHeadersSerializer(), TEST_READER, new ProtobufMessageMapper(), SCHEMA, metrics, internalTopics, true).serializer();
        final var headers = new RecordHeaders();
        final var struct = sensorStruct("k", 1);

        assertThatThrownBy(() -> serializer.serialize("sensors", headers, struct)).isInstanceOf(SerializationException.class);
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "write", "reason", "registry"));
    }

    @Test
    void namesTheTopicWhenTheRegistryCanNotBeReached() {
        final var unreachable = new SchemaRegistryUnreachableException(
                "Schema registry https://sr did not answer within 10 seconds when KSML registered a schema for artifact 'sensors-value'",
                "Check that the registry runs and that KSML can reach it.", null);
        final Serializer<Object> failing = (topic, data) -> {
            throw new SerializationException("Error registering Protobuf schema", new RuntimeException(unreachable));
        };
        final var serializer = new ProtobufSerde("my_protobuf", failing, TEST_READER, new ProtobufMessageMapper(), SCHEMA, metrics, internalTopics, false).serializer();
        final var struct = sensorStruct("s1", 7);

        assertThatThrownBy(() -> serializer.serialize("sensors", struct))
                .isInstanceOf(SchemaRegistryUnreachableException.class)
                .hasMessage("KSML schema registry error: Schema registry https://sr did not answer within 10 seconds when KSML registered "
                        + "a schema for artifact 'sensors-value' for topic 'sensors'. Check that the registry runs and that KSML can reach it.");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "write", "reason", "registry"));
    }

    @Test
    void doesNotCallOrCountTheRegistryOnAnInternalTopic() {
        internalTopics.set(Set.of("app-step-repartition"));
        final Serializer<Object> failing = (topic, data) -> {
            throw new SerializationException("no registry");
        };
        final var serializer = new ProtobufSerde("my_protobuf", failing, TEST_READER, new ProtobufMessageMapper(), SCHEMA, metrics, internalTopics, false).serializer();

        assertThat(serializer.serialize("app-step-repartition", sensorStruct("s1", 7))).isNotEmpty();
        assertThat(counted).isEmpty();
    }

    @Test
    void writesWithTheSerializerOfThePinnedVersion() {
        final var pinned = new CapturingSerializer();
        final var pinner = new FixedPinner(pinned, null);
        final var serde = new ProtobufSerde("my_protobuf", registrySerializer, TEST_READER, new ProtobufMessageMapper(), SCHEMA, metrics, internalTopics, pinner, null, true);

        serde.serializer().serialize("sensors", sensorStruct("s1", 7));
        serde.serializer().serialize("sensors", new RecordHeaders(), sensorStruct("s2", 8));

        assertThat(pinned.calls).isEqualTo(2);
        assertThat(((DynamicMessage) pinned.last).getField(SENSOR.findFieldByName("id"))).isEqualTo("s2");
        assertThat(registrySerializer.calls).isZero();
        assertThat(pinner.asked).containsExactly("sensors key pp.serde.Sensor", "sensors key pp.serde.Sensor");
    }

    @Test
    void countsAMissingMatchingVersionAsSchemaError() {
        final var noMatch = new ProtobufVersionPinner.NoMatchingVersionException("no version of subject 'sensors-value' has the shape of message pp.serde.Sensor");
        final var serializer = new ProtobufSerde("my_protobuf", registrySerializer, TEST_READER, new ProtobufMessageMapper(), SCHEMA, metrics, internalTopics,
                new FixedPinner(null, noMatch), null, false).serializer();
        final var struct = sensorStruct("s1", 7);

        assertThatThrownBy(() -> serializer.serialize("sensors", struct)).isSameAs(noMatch);
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "write", "reason", "schema"));
    }

    @Test
    void doesNotPinAVersionForAnInternalTopicOrANullValue() {
        internalTopics.set(Set.of("app-step-repartition"));
        final var pinner = new FixedPinner(null, new IllegalStateException("not used"));
        final var serializer = new ProtobufSerde("my_protobuf", registrySerializer, TEST_READER, new ProtobufMessageMapper(), SCHEMA, metrics, internalTopics,
                pinner, null, false).serializer();

        assertThat(serializer.serialize("app-step-repartition", sensorStruct("s1", 7))).isNotEmpty();
        serializer.serialize("sensors", new DataStruct(SCHEMA, true));
        assertThat(pinner.asked).isEmpty();
    }

    // Pins every topic to one serializer, or fails with one error
    private static final class FixedPinner extends ProtobufVersionPinner<String> {
        private final Serializer<Object> serializer;
        private final RuntimeException failure;
        private final List<String> asked = new ArrayList<>();

        FixedPinner(Serializer<Object> serializer, RuntimeException failure) {
            super("my_protobuf");
            this.serializer = serializer;
            this.failure = failure;
        }

        @Override
        public Pin pin(String topic, boolean isKey, Descriptor local) {
            asked.add(topic + (isKey ? " key " : " value ") + local.getFullName());
            if (failure != null) throw failure;
            return new Pin("subject 'x'", new RegisteredVersion("1", 1), serializer);
        }

        @Override
        protected String subject(String topic, boolean isKey, Descriptor local) {
            return topic;
        }

        @Override
        protected String describe(String subject) {
            return subject;
        }

        @Override
        protected List<RegisteredVersion> versions(String subject) {
            return List.of();
        }

        @Override
        protected Descriptor message(String subject, RegisteredVersion version, String fullName) {
            return null;
        }

        @Override
        protected Serializer<Object> createSerializer(String subject, RegisteredVersion version, boolean isKey) {
            return serializer;
        }
    }

    private static class FailingWithHeadersSerializer implements Serializer<Object> {
        @Override
        public byte[] serialize(String topic, Object data) {
            throw new IllegalStateException("not used");
        }

        @Override
        public byte[] serialize(String topic, Headers headers, Object data) {
            throw new SerializationException("Schema registry is not reachable");
        }
    }

    private static class CapturingSerializer implements Serializer<Object> {
        private Object last;
        private int calls;

        @Override
        public byte[] serialize(String topic, Object data) {
            last = data;
            calls++;
            return new byte[0];
        }
    }
}
