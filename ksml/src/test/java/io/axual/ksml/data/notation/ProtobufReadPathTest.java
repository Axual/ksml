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

import io.apicurio.registry.resolver.client.RegistryArtifactReference;
import io.axual.ksml.data.notation.protobuf.ProtoFileParser;
import io.axual.ksml.data.notation.protobuf.ProtobufDescriptorSchemaMapper;
import io.axual.ksml.data.notation.protobuf.ProtobufHeaderException;
import io.axual.ksml.data.notation.protobuf.ProtobufSerde;
import io.axual.ksml.data.notation.protobuf.apicurio.ApicurioProtobufNotationProvider;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.notation.MockApicurioSchemaRegistryClient;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class ProtobufReadPathTest {
    private static final String PROTO = """
            syntax = "proto3";
            package readpath;
            message Sensor { string id = 1; int64 value = 2; }
            """;
    private static final StructType TYPE = new StructType(new ProtobufDescriptorSchemaMapper()
            .toDataSchema(ProtoFileParser.parse(Map.of("sensor.proto", PROTO), "sensor.proto").findMessageTypeByName("Sensor")));

    private static final Map<String, String> CUSTOMER_PROTOS = Map.of(
            "customer.proto", """
                    syntax = "proto3";
                    package readpath;
                    import "shop/address.proto";
                    import "google/protobuf/timestamp.proto";
                    message Customer { string id = 1; readpath.shop.Address home = 2; google.protobuf.Timestamp since = 3; }
                    """,
            "shop/address.proto", """
                    syntax = "proto3";
                    package readpath.shop;
                    message Address { string city = 1; }
                    """);

    private final MockApicurioSchemaRegistryClient registryClient = spy(new MockApicurioSchemaRegistryClient());
    private final List<Map<String, String>> counted = new ArrayList<>();

    private Notation notation() {
        final NotationMetrics metrics = (name, tags) -> {
            assertThat(name).isEqualTo(ProtobufSerde.ERRORS_METRIC);
            counted.add(tags);
        };
        final var context = new NotationContext("my_protobuf", null, metrics, null, null, registryClient.configs());
        return new ApicurioProtobufNotationProvider(registryClient).createNotation(context);
    }

    private static DataStruct sensor(String id, long value) {
        final var result = new DataStruct(TYPE.schema());
        result.put("id", new DataString(id));
        result.put("value", new DataLong(value));
        return result;
    }

    @Test
    void readsWhatItWritesAndCallsTheRegistryOncePerSchemaId() {
        for (final boolean isKey : new boolean[]{false, true}) {
            final var serde = notation().serde(TYPE, isKey);
            final var bytes = serde.serializer().serialize("sensors", sensor("s1", 7));
            assertThat(bytes[0]).isZero();
            serde.deserializer().deserialize("sensors", bytes);

            clearInvocations(registryClient);
            final var result = (DataStruct) serde.deserializer().deserialize("sensors", bytes);

            verifyNoInteractions(registryClient);
            assertThat(result.get("id")).isEqualTo(new DataString("s1"));
            assertThat(result.get("value")).isEqualTo(new DataLong(7L));
        }
        assertThat(counted).isEmpty();
    }

    @Test
    void writesAndReadsAMessageWithAnImportAndATimestamp() {
        final var type = new StructType(new ProtobufDescriptorSchemaMapper()
                .toDataSchema(ProtoFileParser.parse(CUSTOMER_PROTOS, "customer.proto").findMessageTypeByName("Customer")));
        final var home = new DataStruct();
        home.put("city", new DataString("Utrecht"));
        final var since = new DataStruct();
        since.put("seconds", new DataLong(1L));
        since.put("nanos", new DataInteger(2));
        final var customer = new DataStruct(type.schema());
        customer.put("id", new DataString("c1"));
        customer.put("home", home);
        customer.put("since", since);
        final var serde = notation().serde(type, false);

        final var bytes = serde.serializer().serialize("customers", customer);
        final var result = (DataStruct) serde.deserializer().deserialize("customers", bytes);

        // The serializer registers the imported files as references of the schema
        final ArgumentCaptor<Set<RegistryArtifactReference>> references = ArgumentCaptor.captor();
        verify(registryClient, atLeastOnce()).createSchema(any(), any(), any(), any(), any(), anyBoolean(), any(), references.capture());
        assertThat(references.getValue()).extracting(RegistryArtifactReference::getName)
                .containsExactlyInAnyOrder("shop/address.proto", "google/protobuf/timestamp.proto");
        assertThat(result.get("id")).isEqualTo(new DataString("c1"));
        assertThat(((DataStruct) result.get("home")).get("city")).isEqualTo(new DataString("Utrecht"));
        assertThat(((DataStruct) result.get("since")).get("seconds")).isEqualTo(new DataLong(1L));
        assertThat(((DataStruct) result.get("since")).get("nanos")).isEqualTo(new DataInteger(2));
        assertThat(counted).isEmpty();
    }

    @Test
    void failsARecordWithoutTheApicurioHeader() {
        final var deserializer = notation().serde(TYPE, false).deserializer();
        final var data = new byte[]{0x0a, 0x02, 0x73, 0x31};

        assertThatThrownBy(() -> deserializer.deserialize("sensors", data))
                .hasRootCauseInstanceOf(ProtobufHeaderException.class)
                .rootCause()
                .hasMessageContaining("not the magic byte 0x00");
        assertThat(counted).containsExactly(Map.of("topic", "sensors", "direction", "read", "reason", "header"));
    }

    @Test
    void turnsOnTheSchemaLookup() {
        assertThat(notation().schemaLookup()).isNotNull();
    }
}
