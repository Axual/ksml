package io.axual.ksml.data.notation.protobuf.confluent;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library - Protobuf Confluent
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
import io.axual.ksml.data.exception.RecordSchemaException;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.confluent.kafka.schemaregistry.client.MockSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfluentProtobufVersionPinnerTest {
    private static final String V1 = """
            syntax = "proto3";
            package pp.confluent;
            message Sensor { string id = 1; int64 value = 2; }
            """;
    // The same shape with an option, so the normalized lookup does not find it
    private static final String V1_WITH_OPTION = V1.replace("package pp.confluent;", "package pp.confluent;\noption java_package = \"com.example\";");
    private static final String V2 = V1_WITH_OPTION.replace("int64 value = 2;", "int64 value = 2; string unit = 3;");
    private static final Descriptor LOCAL = ProtoFileParser.parse(Map.of("sensor.proto", V1), "sensor.proto").findMessageTypeByName("Sensor");

    private final MockSchemaRegistryClient client = new MockSchemaRegistryClient(List.of(new ProtobufSchemaProvider()));

    private static Map<String, Object> configs(Object... keysAndValues) {
        final var result = new HashMap<String, Object>();
        result.put("schema.registry.url", "mock://pinner");
        result.put("auto.register.schemas", false);
        for (var index = 0; index < keysAndValues.length; index += 2) result.put((String) keysAndValues[index], keysAndValues[index + 1]);
        return result;
    }

    private ConfluentProtobufVersionPinner pinner() {
        return ConfluentProtobufVersionPinner.create("my_protobuf", client, configs());
    }

    private int register(String proto) throws Exception {
        return client.register("sensors-value", new ProtobufSchema(proto));
    }

    private static DynamicMessage sensor() {
        return DynamicMessage.newBuilder(LOCAL)
                .setField(LOCAL.findFieldByName("id"), "s1")
                .setField(LOCAL.findFieldByName("value"), 7L)
                .build();
    }

    @Test
    void picksNothingWhenTheSettingsRegisterOrPickTheSchema() {
        assertThat(ConfluentProtobufVersionPinner.create("my_protobuf", client, configs("auto.register.schemas", true))).isNull();
        assertThat(ConfluentProtobufVersionPinner.create("my_protobuf", client, configs("use.latest.version", true))).isNull();
        assertThat(ConfluentProtobufVersionPinner.create("my_protobuf", client, configs("use.schema.id", 5))).isNull();
        assertThat(ConfluentProtobufVersionPinner.create("my_protobuf", null, configs())).isNull();
        assertThat(pinner()).isNotNull();
    }

    @Test
    void writesTheVersionThatTheNormalizedLookupFinds() throws Exception {
        final var id = client.register("sensors-value", new ProtobufSchema(V1), true);
        register(V2);

        final var pin = pinner().pin("sensors", false, LOCAL);

        assertThat(pin.version().id()).isEqualTo(id);
        assertThat(pin.version().version()).isEqualTo("1");
    }

    @Test
    void writesTheMatchingVersionWhenANewerVersionHasMoreFields() throws Exception {
        final var v1 = register(V1_WITH_OPTION);
        final var v2 = register(V2);
        assertThat(v2).isNotEqualTo(v1);

        final var pin = pinner().pin("sensors", false, LOCAL);
        final var bytes = pin.serializer().serialize("sensors", sensor());

        assertThat(pin.subject()).isEqualTo("subject 'sensors-value'");
        assertThat(pin.version().id()).isEqualTo(v1);
        assertThat(bytes[0]).isZero();
        assertThat(ByteBuffer.wrap(bytes, 1, 4).getInt()).isEqualTo(v1);
        try (final var deserializer = new KafkaProtobufDeserializer<>(client, Map.of("schema.registry.url", "mock://pinner"))) {
            final var read = (DynamicMessage) deserializer.deserialize("sensors", bytes);
            assertThat(read.getField(read.getDescriptorForType().findFieldByName("id"))).isEqualTo("s1");
            assertThat(read.getField(read.getDescriptorForType().findFieldByName("value"))).isEqualTo(7L);
        }
    }

    @Test
    void namesTheSubjectAndTheDifferenceWhenNoVersionMatches() throws Exception {
        register(V2);
        final var pinner = pinner();

        assertThatThrownBy(() -> pinner.pin("sensors", false, LOCAL))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("no version of subject 'sensors-value' has the shape of message pp.confluent.Sensor")
                .hasMessageContaining("in version 1, the registered schema has field 3 (unit)");
    }

    @Test
    void failsWhenTheSubjectIsUnknown() {
        final var pinner = pinner();

        assertThatThrownBy(() -> pinner.pin("sensors", true, LOCAL))
                .isInstanceOf(RecordSchemaException.class)
                .hasMessageContaining("subject 'sensors-key' has no schema versions in the registry");
    }
}
