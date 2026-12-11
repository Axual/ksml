package io.axual.ksml.data.notation;

/*-
 * ========================LICENSE_START=================================
 * KSML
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

import io.axual.ksml.data.compare.EqualityFlags;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.confluent.MockConfluentSchemaRegistryClient;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufStructSchema;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.notation.protobuf.confluent.ConfluentProtobufNotationProvider;
import io.axual.ksml.data.object.DataEnum;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.schema.EnumSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.EnumType;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.data.util.HiddenKeys;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtobufTests {
    private static final String PROTO = """
            syntax = "proto3";
            package io.axual.ksml.data.test;
            message TestSchema {
              string name = 1;
              int32 age = 2;
              AddressSchema address = 3;
              AddressSchema shippingAddress = 4;
              EyeColor eyeColor = 5;
              repeated int64 luckyNumbers = 6;
              oneof accountNumber {
                int64 bban = 23;
                string iban = 24;
              }
            }
            message AddressSchema {
              string street = 11;
              string postalCode = 12;
              string city = 13;
              string country = 14;
            }
            enum EyeColor { UNKNOWN = 0; BLUE = 1; GREEN = 2; BROWN = 3; GREY = 4; }
            """;
    private static final ProtobufStructSchema SCHEMA = new ProtobufDescriptorSchemaMapper()
            .toDataSchema(ProtoFileParser.parse(Map.of("test.proto", PROTO), "test.proto").findMessageTypeByName("TestSchema"));

    @Test
    void apicurioSerdeTest() {
        final var registryClient = new MockApicurioSchemaRegistryClient();
        roundTrip(new ApicurioProtobufNotationProvider(registryClient).createNotation(new NotationContext(registryClient.configs())));
    }

    @Test
    void confluentSerdeTest() {
        final var registryClient = new MockConfluentSchemaRegistryClient();
        roundTrip(new ConfluentProtobufNotationProvider(registryClient).createNotation(new NotationContext(registryClient.configs())));
    }

    @Test
    void writesAndReadsATombstone() {
        final var registryClient = new MockApicurioSchemaRegistryClient();
        final var notation = new ApicurioProtobufNotationProvider(registryClient).createNotation(new NotationContext(registryClient.configs()));
        final var serde = notation.serde(new StructType(SCHEMA), false);

        assertThat(serde.serializer().serialize("topic", new RecordHeaders(), new DataStruct(SCHEMA, true))).isNull();
        final var output = (DataStruct) serde.deserializer().deserialize("topic", new RecordHeaders(), (byte[]) null);
        assertThat(output.isNull()).isTrue();
        assertThat(output.type().schema()).isSameAs(SCHEMA);
    }

    @Test
    void failsForATypeWithoutAProtobufMessage() {
        final var registryClient = new MockApicurioSchemaRegistryClient();
        final var notation = new ApicurioProtobufNotationProvider(registryClient).createNotation(new NotationContext(registryClient.configs()));
        final var type = new StructType(new StructSchema("io.axual.ksml.data.test", "TestSchema", null, List.of(), false));

        assertThatThrownBy(() -> notation.serde(type, false))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Notation apicurio_protobuf has no Protobuf message for the value type")
                .hasMessageContaining("such as \"apicurio_protobuf:SensorData\"");
    }

    private static void roundTrip(Notation notation) {
        final var input = testStruct();
        final var serde = notation.serde(input.type(), false);
        final var headers = new RecordHeaders();
        final var bytes = serde.serializer().serialize("topic", headers, input);
        final var output = (DataStruct) serde.deserializer().deserialize("topic", headers, bytes);

        assertThat(output.containsKey(HiddenKeys.DESCRIPTOR)).isTrue();
        final var equal = input.equals(HiddenKeys.strip(output), new EqualityFlags());
        assertThat(equal.isEqual()).as("Input data should match output data\n" + equal.toString(true)).isTrue();
        assertThat(output.type().schema()).isSameAs(SCHEMA);
    }

    private static DataStruct testStruct() {
        final var address = new DataStruct((StructSchema) SCHEMA.field("address").schema());
        address.put("street", new DataString("Jaarbeursplein 22"));
        address.put("postalCode", new DataString("3521AP"));
        address.put("city", new DataString("Utrecht"));
        address.put("country", new DataString("Netherlands"));

        final var luckyNumbers = new DataList(DataLong.DATATYPE);
        luckyNumbers.add(new DataLong(7L));
        luckyNumbers.add(new DataLong(13L));
        luckyNumbers.add(new DataLong(1111111111111111111L));

        final var result = new DataStruct(SCHEMA);
        result.put("name", new DataString("Jim Kirk"));
        result.put("age", new DataInteger(74));
        result.put("address", address);
        result.put("eyeColor", new DataEnum(new EnumType((EnumSchema) SCHEMA.field("eyeColor").schema()), "BLUE"));
        result.put("luckyNumbers", luckyNumbers);
        result.put("iban", new DataString("NL99BANK123456789"));
        return result;
    }
}
